-- `NULL` keeps the blocks of the files as long as the tiles, as before
ALTER TYPE "StacDataProviderDefinition" ADD ATTRIBUTE file_cache_ttl_secs int;
