-- The WildLIVE! portal returns different data depending on who asks:
-- anonymous users get reduced resolution, logged-in users get what their
-- portal rights allow. The cached API results are therefore kept per auth
-- scope ('' for anonymous access, otherwise derived from the WildLIVE! user).
-- The tables only cache today's API responses, so their rows are dropped
-- instead of being assigned to a scope.

TRUNCATE wildlive_projects, wildlive_stations, wildlive_captures;

ALTER TABLE wildlive_projects ADD COLUMN auth_scope text NOT NULL;
ALTER TABLE wildlive_projects DROP CONSTRAINT wildlive_projects_pkey;
ALTER TABLE wildlive_projects ADD PRIMARY KEY (
    provider_id, auth_scope, cache_date, project_id
) DEFERRABLE;

ALTER TABLE wildlive_stations ADD COLUMN auth_scope text NOT NULL;
ALTER TABLE wildlive_stations DROP CONSTRAINT wildlive_stations_pkey;
ALTER TABLE wildlive_stations ADD PRIMARY KEY (
    provider_id, auth_scope, cache_date, project_id, station_id
) DEFERRABLE;

ALTER TABLE wildlive_captures ADD COLUMN auth_scope text NOT NULL;
ALTER TABLE wildlive_captures DROP CONSTRAINT wildlive_captures_pkey;
ALTER TABLE wildlive_captures ADD PRIMARY KEY (
    provider_id, auth_scope, cache_date, project_id, image_object_id
) DEFERRABLE;
