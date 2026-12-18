-- `NULL` means that the items of the provider cannot be filtered by their
-- cloud cover, which is what existing providers did
ALTER TYPE "StacDataProviderDefinition"
ADD ATTRIBUTE cloud_cover_property text;
