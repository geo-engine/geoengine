-- Protects the entries that every database has from its creation on,
-- cf. `populate_current_schema`.
-- Code and migrations rely on them, so they must not be removed.
-- Each table references the protected rows with `ON DELETE RESTRICT`,
-- which also stops cascades, clean-up queries, migrations and manual SQL.
-- The application checks this as well and returns more helpful errors.
--
-- The admin user is protected through its `admin` role:
-- deleting the user would cascade to that row of `user_roles`.
--
-- Not covered here: revoking the roles of registered and anonymous users
-- from other users. That would also stop the cascade when a user is deleted,
-- so the application checks it.

CREATE TABLE default_roles (
    role_id uuid PRIMARY KEY REFERENCES roles (id) ON DELETE RESTRICT
);

CREATE TABLE default_user_roles (
    user_id uuid NOT NULL,
    role_id uuid NOT NULL,
    PRIMARY KEY (user_id, role_id),
    FOREIGN KEY (user_id, role_id) REFERENCES user_roles (
        user_id, role_id
    ) ON DELETE RESTRICT
);

CREATE TABLE default_layer_collections (
    layer_collection_id uuid PRIMARY KEY REFERENCES layer_collections (
        id
    ) ON DELETE RESTRICT
);

-- references the unique index
-- on `permissions (role_id, permission, layer_collection_id)`
CREATE TABLE default_permissions (
    role_id uuid NOT NULL,
    permission "Permission" NOT NULL,
    layer_collection_id uuid NOT NULL,
    PRIMARY KEY (role_id, permission, layer_collection_id),
    FOREIGN KEY (
        role_id, permission, layer_collection_id
    ) REFERENCES permissions (
        role_id, permission, layer_collection_id
    ) ON DELETE RESTRICT
);
