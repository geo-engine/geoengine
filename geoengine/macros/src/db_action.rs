use crate::Result;
use proc_macro2::{Group, Span, TokenStream, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    Block, Expr, Ident, ItemFn, Pat, ReturnType, Stmt, Token, Type,
    parse::{Parse, ParseStream},
};

/// The context that `#[db_action(…)]` adds to a failure of the database.
#[derive(Debug)]
enum DbActionContext {
    /// `#[db_action(Selector { … })]`: the selector is built before the body runs.
    Eager(Expr),
    /// `#[db_action(with = || Selector { … })]`: the closure is called after the body, and only if
    /// the database failed.
    Lazy(Expr),
}

impl Parse for DbActionContext {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.is_empty() {
            return Err(input.error(
                "`#[db_action]` needs the context selector that names the action, \
                 e.g. `#[db_action(project_error::DeleteProject { project })]`",
            ));
        }

        if input.peek(syn::Ident) && input.peek2(Token![=]) && !input.peek2(Token![==]) {
            let key: Ident = input.parse()?;
            if key != "with" {
                return Err(syn::Error::new(
                    key.span(),
                    "unknown argument, expected `with = || Selector { … }`",
                ));
            }
            input.parse::<Token![=]>()?;
            return Ok(Self::Lazy(input.parse()?));
        }

        Ok(Self::Eager(input.parse()?))
    }
}

/// Wraps the body of a db function in a block of type `DbResult<T, E>` and names the action once
/// for a failure of the database, see the docs of `geoengine_macros::db_action`.
pub fn db_action(attr: TokenStream, item: &TokenStream) -> Result<TokenStream> {
    let context: DbActionContext = syn::parse2(attr)?;
    let mut function: ItemFn = syn::parse2(item.clone())?;

    if function.sig.asyncness.is_some() {
        let ReturnType::Type(_, return_type) = &function.sig.output else {
            return Err(syn::Error::new_spanned(
                &function.sig,
                "`#[db_action]` needs the return type `Result<T, E>` (or an alias of it), \
                 where `E` is the error of the action or one that it converts into",
            ));
        };
        let block = &function.block;
        let body = wrap_body(&context, &quote!(async #block), return_type);
        *function.block = syn::parse2(quote!({ #body }))?;
        return Ok(function.into_token_stream());
    }

    // `#[async_trait]` on the impl block expands before the attributes of its methods, so the
    // method arrives here as a plain `fn` that returns a boxed future.
    if wrap_async_trait_body(&context, &mut function.block)? {
        return Ok(function.into_token_stream());
    }

    Err(syn::Error::new_spanned(
        function.sig.fn_token,
        "`#[db_action]` can only be used on an `async fn`, \
         or on an `async fn` in an `#[async_trait]` impl",
    ))
}

/// The expression that runs the typed body and adds the context to a failure of the database.
///
/// `return_type` is the return type of the function as written, e.g. `Result<T, E>` or an alias
/// like `Result<T>`, from which `db_action_body` takes `T` and `E`.
fn wrap_body(context: &DbActionContext, body: &TokenStream, return_type: &Type) -> TokenStream {
    let context_var = Ident::new("db_action_context", Span::mixed_site());
    let typed_body = quote! {
        crate::util::postgres::db_action_body::<#return_type, _, _, _>(#body).await
    };

    match context {
        DbActionContext::Eager(selector) => quote! {
            let #context_var = #selector;
            crate::util::postgres::DbResultExt::db_context(#typed_body, #context_var)
        },
        DbActionContext::Lazy(selector) => quote! {
            crate::util::postgres::DbResultExt::with_db_context(#typed_body, #selector)
        },
    }
}

/// Wraps the body of a method that `#[async_trait]` has already expanded:
///
/// ```ignore
/// Box::pin(async move {
///     /* … */
///     let __self = self;
///     let __ret: Result<T, E> = { body };
///     __ret
/// })
/// ```
///
/// Returns `false` if the block does not have this shape.
fn wrap_async_trait_body(context: &DbActionContext, block: &mut Block) -> Result<bool> {
    let [Stmt::Expr(Expr::Call(call), None)] = block.stmts.as_mut_slice() else {
        return Ok(false);
    };
    let is_box_pin = matches!(
        &*call.func,
        Expr::Path(path) if path.path.segments.last().is_some_and(|s| s.ident == "pin")
    );
    if !is_box_pin || call.args.len() != 1 {
        return Ok(false);
    }
    let Some(Expr::Async(async_block)) = call.args.first_mut() else {
        return Ok(false);
    };

    let stmts = &mut async_block.block.stmts;
    let Some(index) = stmts.iter().position(is_async_trait_return) else {
        return Ok(false);
    };
    let Stmt::Local(local) = &mut stmts[index] else {
        return Ok(false);
    };
    let (Pat::Type(pat_type), Some(init)) = (&local.pat, &mut local.init) else {
        return Ok(false);
    };

    // `#[async_trait]` renames `self` to `__self` in the body, but not in our attribute
    let context = match context {
        DbActionContext::Eager(selector) => {
            DbActionContext::Eager(syn::parse2(replace_self(selector.to_token_stream()))?)
        }
        DbActionContext::Lazy(selector) => {
            DbActionContext::Lazy(syn::parse2(replace_self(selector.to_token_stream()))?)
        }
    };

    let body = &init.expr;
    let wrapped = wrap_body(&context, &quote!(async #body), &pat_type.ty);
    *init.expr = syn::parse2(quote!({ #wrapped }))?;

    Ok(true)
}

/// Whether the statement is `let __ret: R = …;` of `#[async_trait]`.
fn is_async_trait_return(stmt: &Stmt) -> bool {
    let Stmt::Local(local) = stmt else {
        return false;
    };
    let Pat::Type(pat_type) = &local.pat else {
        return false;
    };
    matches!(&*pat_type.pat, Pat::Ident(ident) if ident.ident == "__ret")
}

fn replace_self(tokens: TokenStream) -> TokenStream {
    tokens
        .into_iter()
        .map(|token| match token {
            TokenTree::Ident(ident) if ident == "self" => {
                TokenTree::Ident(Ident::new("__self", ident.span()))
            }
            TokenTree::Group(group) => {
                let mut replaced = Group::new(group.delimiter(), replace_self(group.stream()));
                replaced.set_span(group.span());
                TokenTree::Group(replaced)
            }
            token => token,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_eq_pretty;

    #[test]
    fn it_wraps_the_body_of_an_async_fn() {
        let input = quote! {
            /// Deletes a project.
            #[allow(clippy::too_many_lines)]
            async fn delete_project(&self, project: ProjectId) -> Result<(), ProjectDbError> {
                let mut conn = self.conn_pool.get().await?;
                Ok(())
            }
        };

        let output = quote! {
            /// Deletes a project.
            #[allow(clippy::too_many_lines)]
            async fn delete_project(&self, project: ProjectId) -> Result<(), ProjectDbError> {
                let db_action_context = project_error::DeleteProject { project };
                crate::util::postgres::DbResultExt::db_context(
                    crate::util::postgres::db_action_body::<Result<(), ProjectDbError>, _, _, _>(async {
                        let mut conn = self.conn_pool.get().await?;
                        Ok(())
                    })
                    .await,
                    db_action_context
                )
            }
        };

        assert_eq_pretty!(
            db_action(quote! { project_error::DeleteProject { project } }, &input)
                .unwrap()
                .to_string(),
            output.to_string()
        );
    }

    #[test]
    fn it_wraps_the_body_with_a_lazy_context() {
        let input = quote! {
            async fn load_layer(&self, layer: &LayerId) -> crate::Result<Layer, ProjectDbError> {
                Ok(load(layer).await?)
            }
        };

        let output = quote! {
            async fn load_layer(&self, layer: &LayerId) -> crate::Result<Layer, ProjectDbError> {
                crate::util::postgres::DbResultExt::with_db_context(
                    crate::util::postgres::db_action_body::<crate::Result<Layer, ProjectDbError>, _, _, _>(async {
                        Ok(load(layer).await?)
                    })
                    .await,
                    || LoadLayer { layer: layer.clone() }
                )
            }
        };

        assert_eq_pretty!(
            db_action(
                quote! { with = || LoadLayer { layer: layer.clone() } },
                &input
            )
            .unwrap()
            .to_string(),
            output.to_string()
        );
    }

    #[test]
    fn it_wraps_the_body_of_an_async_trait_method() {
        // the shape of `#[async_trait]` 0.1
        let input = quote! {
            fn list<'life0, 'async_trait>(
                &'life0 self,
                limit: u32,
            ) -> Pin<Box<dyn Future<Output = Result<Vec<Model>, MlError>> + Send + 'async_trait>>
            where
                'life0: 'async_trait,
                Self: 'async_trait,
            {
                Box::pin(async move {
                    if let ::core::option::Option::Some(__ret) =
                        ::core::option::Option::None::<Result<Vec<Model>, MlError>>
                    {
                        #[allow(unreachable_code)]
                        return __ret;
                    }
                    let __self = self;
                    let limit = limit;
                    let __ret: Result<Vec<Model>, MlError> = {
                        list(&__self.pool, limit).await?
                    };
                    #[allow(unreachable_code)]
                    __ret
                })
            }
        };

        let output = quote! {
            fn list<'life0, 'async_trait>(
                &'life0 self,
                limit: u32,
            ) -> Pin<Box<dyn Future<Output = Result<Vec<Model>, MlError>> + Send + 'async_trait>>
            where
                'life0: 'async_trait,
                Self: 'async_trait,
            {
                Box::pin(async move {
                    if let ::core::option::Option::Some(__ret) =
                        ::core::option::Option::None::<Result<Vec<Model>, MlError>>
                    {
                        #[allow(unreachable_code)]
                        return __ret;
                    }
                    let __self = self;
                    let limit = limit;
                    let __ret: Result<Vec<Model>, MlError> = {
                        let db_action_context = ml_error::ListModels { user: __self.user };
                        crate::util::postgres::DbResultExt::db_context(
                            crate::util::postgres::db_action_body::<Result<Vec<Model>, MlError>, _, _, _>(async {
                                list(&__self.pool, limit).await?
                            })
                            .await,
                            db_action_context
                        )
                    };
                    #[allow(unreachable_code)]
                    __ret
                })
            }
        };

        assert_eq_pretty!(
            db_action(quote! { ml_error::ListModels { user: self.user } }, &input)
                .unwrap()
                .to_string(),
            output.to_string()
        );
    }

    #[test]
    fn it_takes_the_types_of_an_alias_of_result() {
        let input = quote! {
            async fn load_layer(&self, layer: &LayerId) -> Result<Layer> {
                Ok(load(layer).await?)
            }
        };

        let output = quote! {
            async fn load_layer(&self, layer: &LayerId) -> Result<Layer> {
                let db_action_context = layer_error::LoadLayer { layer: layer.clone() };
                crate::util::postgres::DbResultExt::db_context(
                    crate::util::postgres::db_action_body::<Result<Layer>, _, _, _>(async {
                        Ok(load(layer).await?)
                    })
                    .await,
                    db_action_context
                )
            }
        };

        assert_eq_pretty!(
            db_action(
                quote! { layer_error::LoadLayer { layer: layer.clone() } },
                &input
            )
            .unwrap()
            .to_string(),
            output.to_string()
        );
    }

    #[test]
    fn it_fails() {
        let async_fn = quote! {
            async fn f(&self) -> Result<(), E> { Ok(()) }
        };

        // no selector
        assert!(db_action(quote! {}, &async_fn).is_err());
        // unknown argument
        assert!(db_action(quote! { lazy = || Sel }, &async_fn).is_err());
        // not async
        assert!(
            db_action(
                quote! { Sel },
                &quote! { fn f() -> Result<(), E> { Ok(()) } }
            )
            .is_err()
        );
        // no return type
        assert!(db_action(quote! { Sel }, &quote! { async fn f() {} }).is_err());
    }

    #[test]
    fn it_explains_the_errors() {
        let message = |attr: TokenStream, item: TokenStream| {
            db_action(attr, &item)
                .expect_err("the macro should reject the input")
                .to_string()
        };

        assert_eq!(
            message(
                quote! { Sel },
                quote! { fn f() -> Result<(), E> { Ok(()) } }
            ),
            "`#[db_action]` can only be used on an `async fn`, \
             or on an `async fn` in an `#[async_trait]` impl"
        );
        assert_eq!(
            message(quote! { Sel }, quote! { async fn f() {} }),
            "`#[db_action]` needs the return type `Result<T, E>` (or an alias of it), \
             where `E` is the error of the action or one that it converts into"
        );
    }
}
