#!/bin/sh
set -eu

exec mongosh --quiet \
  -u "${MONGO_INITDB_ROOT_USERNAME:?set MONGO_INITDB_ROOT_USERNAME}" \
  -p "${MONGO_INITDB_ROOT_PASSWORD:?set MONGO_INITDB_ROOT_PASSWORD}" \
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
