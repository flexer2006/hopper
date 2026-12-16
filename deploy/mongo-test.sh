#!/bin/sh
set -eu

root_pw=${MONGO_INITDB_ROOT_PASSWORD:-}
if [ -z "$root_pw" ] && [ -n "${MONGO_INITDB_ROOT_PASSWORD_FILE:-}" ] && [ -f "$MONGO_INITDB_ROOT_PASSWORD_FILE" ]; then
  root_pw=$(tr -d '\r\n' < "$MONGO_INITDB_ROOT_PASSWORD_FILE")
fi
: "${root_pw:?set MONGO_INITDB_ROOT_PASSWORD or MONGO_INITDB_ROOT_PASSWORD_FILE}"

exec mongosh --quiet \
  -u "${MONGO_INITDB_ROOT_USERNAME:?set MONGO_INITDB_ROOT_USERNAME}" \
  -p "$root_pw" \
  --authenticationDatabase admin \
  --eval '
try {
  const h = db.hello();
  if (!h.setName) {
    rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongo:27017" }] });
    quit(1);
  }
  quit(h.isWritablePrimary ? 0 : 1);
} catch (e) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongo:27017" }] });
  quit(1);
}
'
