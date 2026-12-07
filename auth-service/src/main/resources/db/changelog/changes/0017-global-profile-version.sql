--liquibase formatted sql
-- changeset taska:0017-global-profile-version splitStatements:false
-- comment: Отдельная версия глобального профиля не отзывает сессии и не меняет membership.
ALTER TABLE taska.users ADD COLUMN profile_version bigint NOT NULL DEFAULT 1 CHECK(profile_version>0);

-- Обычный save другой части аккаунта не сбрасывает версию устаревшим значением из ORM.
CREATE FUNCTION taska.global_profile_version() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
  NEW.profile_version := OLD.profile_version;
  IF NEW.display_name IS DISTINCT FROM OLD.display_name THEN
    NEW.profile_version := OLD.profile_version + 1;
  END IF;
  RETURN NEW;
END $body$;
CREATE TRIGGER global_profile_version BEFORE UPDATE ON taska.users
FOR EACH ROW EXECUTE FUNCTION taska.global_profile_version();
