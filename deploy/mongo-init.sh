#!/bin/sh
set -eu

die() { printf 'Error: %s\n' "$1" >&2; exit 1; }

db_name=${HOPPER_MONGO_DB:-hopper}
user=${HOPPER_MONGO_USER:-hopper}
root_user=${MONGO_INITDB_ROOT_USERNAME:-}
pwd=${HOPPER_MONGO_PASSWORD:-}
if [ -z "$pwd" ] && [ -n "${HOPPER_MONGO_PASSWORD_FILE:-}" ] && [ -f "$HOPPER_MONGO_PASSWORD_FILE" ]; then
  pwd=$(tr -d '\r\n' < "$HOPPER_MONGO_PASSWORD_FILE")
fi

[ -n "$db_name" ] && [ "${#db_name}" -le 63 ] || die "HOPPER_MONGO_DB contains invalid characters"
case "$db_name" in
  *[!A-Za-z0-9_-]*) die "HOPPER_MONGO_DB contains invalid characters" ;;
esac
[ -n "$user" ] || die "HOPPER_MONGO_USER must not be empty"
[ -z "$root_user" ] || [ "$user" != "$root_user" ] || die "HOPPER_MONGO_USER must differ from MONGO_INITDB_ROOT_USERNAME"
case "$pwd" in
  *[![:space:]]*) ;;
  *) die "HOPPER_MONGO_PASSWORD must be set" ;;
esac

export HOPPER_MONGO_DB="$db_name"
export HOPPER_MONGO_USER="$user"
export HOPPER_MONGO_PASSWORD="$pwd"

mongosh --quiet --eval '
(() => {
  const { HOPPER_MONGO_DB: dbName, HOPPER_MONGO_USER: user, HOPPER_MONGO_PASSWORD: pwd } = process.env;
  const spec = { pwd, roles: [{ role: "readWrite", db: dbName }], mechanisms: ["SCRAM-SHA-256"] };
  const targetDb = db.getSiblingDB(dbName);
  targetDb.getUser(user, { showCredentials: false })
    ? targetDb.updateUser(user, spec)
    : targetDb.createUser({ user, ...spec });
})();
'
