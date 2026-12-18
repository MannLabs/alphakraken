# Initialization script for MongoDB to create users and roles.

# IMPORTANT: This script is run only once when the MongoDB container is initialized.
# If you change it after the DB has been created, the added commands need to be run manually using mongosh (cf. Readme).

# https://stackoverflow.com/a/53522699
q_MONGO_USER_READWRITE=`jq --arg v "$MONGO_USER_READWRITE" -n '$v'`
q_MONGO_PASSWORD_READWRITE=`jq --arg v "$MONGO_PASSWORD_READWRITE" -n '$v'`
q_MONGO_USER_READ=`jq --arg v "$MONGO_USER_READ" -n '$v'`
q_MONGO_PASSWORD_READ=`jq --arg v "$MONGO_PASSWORD_READ" -n '$v'`
q_MONGO_USER_WEBAPP=`jq --arg v "$MONGO_USER_WEBAPP" -n '$v'`
q_MONGO_PASSWORD_WEBAPP=`jq --arg v "$MONGO_PASSWORD_WEBAPP" -n '$v'`
q_MONGO_USER_ALERTING=`jq --arg v "$MONGO_USER_ALERTING" -n '$v'`
q_MONGO_PASSWORD_ALERTING=`jq --arg v "$MONGO_PASSWORD_ALERTING" -n '$v'`
q_MONGO_USER_REST_API=`jq --arg v "$MONGO_USER_REST_API" -n '$v'`
q_MONGO_PASSWORD_REST_API=`jq --arg v "$MONGO_PASSWORD_REST_API" -n '$v'`
q_MONGO_USER_MCP=`jq --arg v "$MONGO_USER_MCP" -n '$v'`
q_MONGO_PASSWORD_MCP=`jq --arg v "$MONGO_PASSWORD_MCP" -n '$v'`

mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" admin <<EOF
    use krakendb;
    db.createUser({
        user: $q_MONGO_USER_READWRITE,
        pwd: $q_MONGO_PASSWORD_READWRITE,
        roles: ["readWrite"],
    });
    db.createUser({
        user: $q_MONGO_USER_READ,
        pwd: $q_MONGO_PASSWORD_READ,
        roles: ["read"],
    });
    db.createRole({
        role: "webappRole",
        privileges: [
            {
                resource: { db: "krakendb", collection: "project" },
                actions: ["find", "insert", "update", "remove"]
            },
            {
                resource: { db: "krakendb", collection: "settings" },
                actions: ["find", "insert", "update", "remove"]
            },
            {
                resource: { db: "krakendb", collection: "project_settings" },
                actions: ["find", "insert", "update", "remove"]
            },
            {
                resource: { db: "krakendb", collection: "user" },
                actions: ["find", "insert", "update", "remove"]
            },
            {
                resource: { db: "krakendb", collection: "alert_suppression" },
                actions: ["find", "insert", "update", "remove"]
            },
        ],
        roles: ["read"]
    });
    db.createUser({
        user: $q_MONGO_USER_WEBAPP,
        pwd: $q_MONGO_PASSWORD_WEBAPP,
        roles: ["webappRole"]
    });
    db.createRole({
        role: "alertingRole",
        privileges: [
            {
                resource: { db: "krakendb", collection: "alert_issue" },
                actions: ["find", "insert", "update"]
            },
            {
                resource: { db: "krakendb", collection: "alerting_active_instance" },
                actions: ["find", "insert", "update"]
            },
        ],
        roles: ["read"]
    });
    db.createUser({
        user: $q_MONGO_USER_ALERTING,
        pwd: $q_MONGO_PASSWORD_ALERTING,
        roles: ["alertingRole"]
    });
    // like webappRole, but without the admin data (user, alert_suppression)
    // projects and settings are archived and deleted by a status update, so only assignments need `remove`
    db.createRole({
        role: "restApiRole",
        privileges: [
            {
                resource: { db: "krakendb", collection: "project" },
                actions: ["find", "insert", "update"]
            },
            {
                resource: { db: "krakendb", collection: "settings" },
                actions: ["find", "insert", "update"]
            },
            {
                resource: { db: "krakendb", collection: "project_settings" },
                actions: ["find", "insert", "update", "remove"]
            },
        ],
        roles: ["read"]
    });
    db.createUser({
        user: $q_MONGO_USER_REST_API,
        pwd: $q_MONGO_PASSWORD_REST_API,
        roles: ["restApiRole"]
    });
    // the MCP server writes what the REST API writes
    db.createUser({
        user: $q_MONGO_USER_MCP,
        pwd: $q_MONGO_PASSWORD_MCP,
        roles: ["restApiRole"]
    });

    // raw files without a project are assigned to it, cf. FALLBACK_PROJECT_ID; a no-op if it exists
    db.project.updateOne(
        {_id: "_FALLBACK"},
        {\$setOnInsert: {name: "Fallback", status: "active", created_at_: new Date()}},
        {upsert: true}
    );

    db.settings.createIndex({name: 1, version: 1}, {unique: true});
    // alert issues expire 90 days after they were first seen, cf. ALERT_ISSUE_EXPIRY_S
    db.alert_issue.createIndex({first_seen: 1}, {expireAfterSeconds: 7776000});
EOF
