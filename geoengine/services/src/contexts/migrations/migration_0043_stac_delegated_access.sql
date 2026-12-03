-- NULL keeps existing providers on their configured credentials.
ALTER TYPE "StacDataProviderDefinition" ADD ATTRIBUTE delegation_profile text;
ALTER TYPE "StacDataProviderDefinition" ADD ATTRIBUTE collection_role text;

-- Existing tokens have no recorded issuer and cannot be delegated.
ALTER TABLE oidc_session_tokens ADD COLUMN issuer text;
ALTER TABLE oidc_session_tokens
ADD COLUMN access_token_refresh_after timestamp with time zone;
