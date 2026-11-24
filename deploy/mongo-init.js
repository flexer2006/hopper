"use strict";

(() => {
  const dbName = (process.env.HOPPER_MONGO_DB || "hopper").trim();
  const user = (process.env.HOPPER_MONGO_USER || "hopper").trim();
  const rootUser = (process.env.MONGO_INITDB_ROOT_USERNAME || "").trim();
  const pwd = process.env.HOPPER_MONGO_PASSWORD;

  if (!/^[A-Za-z0-9_-]{1,63}$/.test(dbName)) {
    throw new Error("HOPPER_MONGO_DB contains invalid characters");
  }
  if (!user) {
    throw new Error("HOPPER_MONGO_USER must not be empty");
  }
  if (rootUser && user === rootUser) {
    throw new Error("HOPPER_MONGO_USER must differ from MONGO_INITDB_ROOT_USERNAME");
  }
  if (typeof pwd !== "string" || pwd.trim().length === 0) {
    throw new Error("HOPPER_MONGO_PASSWORD must be set");
  }

  const roles = [{ role: "readWrite", db: dbName }];
  const mechanisms = ["SCRAM-SHA-256"];
  const targetDb = db.getSiblingDB(dbName);
  const existing = targetDb.getUser(user, { showCredentials: false });

  if (!existing) {
    targetDb.createUser({ user, pwd, roles, mechanisms });
    return;
  }

  targetDb.updateUser(user, { pwd, roles, mechanisms });
})();
