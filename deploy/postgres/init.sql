\set ON_ERROR_STOP on
\getenv assistant_password ASSISTANT_DB_PASSWORD
\getenv litellm_password LITELLM_DB_PASSWORD

CREATE ROLE assistant LOGIN PASSWORD :'assistant_password';
CREATE ROLE litellm LOGIN PASSWORD :'litellm_password';

CREATE DATABASE assistant_db OWNER assistant;
CREATE DATABASE litellm_db OWNER litellm;

REVOKE CONNECT ON DATABASE assistant_db FROM PUBLIC;
REVOKE CONNECT ON DATABASE litellm_db FROM PUBLIC;
GRANT CONNECT ON DATABASE assistant_db TO assistant;
GRANT CONNECT ON DATABASE litellm_db TO litellm;

\connect assistant_db
CREATE EXTENSION vector;
