# `baton-servicenow` [![Go Reference](https://pkg.go.dev/badge/github.com/conductorone/baton-servicenow.svg)](https://pkg.go.dev/github.com/conductorone/baton-servicenow) ![verify](https://github.com/conductorone/baton-servicenow/actions/workflows/verify.yaml/badge.svg)

`baton-servicenow` is a connector for ServiceNow built using the [Baton SDK](https://github.com/conductorone/baton-sdk). It works with the ServiceNow Table API to sync data about users, groups and roles.

Check out [Baton](https://github.com/conductorone/baton) to learn more about the project in general.

# Prerequisites

To work with the connector, you have to have a running instance of ServiceNow. You can request a free developer instance [here](https://developer.servicenow.com/dev.do).

You can then use credentials to log in as credentials for communicating with API (username and password), or an OAuth client ID and secret (see [OAuth client credentials setup](#oauth-client-credentials-setup)).

Along with this, user represented by the credentials has to have either `admin` role or ACL (Access control list) set up for relevant tables to be able to read and modify tables in Table API.

By default, user without any roles have only restricted access to tables with users and groups. If you assign `admin` role to the user, ACLs for relevant tables are already set up and can use the connector without any additional configuration. If you don't want to use default `admin` role, you can configure ACLs for relevant tables manually. You can find more information about ACLs [here](https://docs.servicenow.com/bundle/utah-platform-security/page/administer/contextual-security/concept/access-control-rules.html).

## OAuth client credentials setup

Instead of a username and password, the connector can authenticate with an OAuth 2.0 client credentials client. If you supply both a client ID and secret and a username and password, the OAuth client credentials take precedence.

1. Enable the grant type. Open **System Properties** (`sys_properties.list`) and create the system property `glide.oauth.inbound.client.credential.grant_type.enabled` as a true/false property set to `true`. It does not exist by default, and without it ServiceNow rejects the client credentials grant.
2. Create a service user, for example an internal integration user with **Web service access only**. Give it the roles the Basic auth user needs (see above).
3. Go to **System OAuth > Application Registry** and click **New**. Choose **New Inbound Integration Experience** or **Create an OAuth API endpoint for external clients**, so that the record is an OAuth client (`oauth_entity`) that uses the **Client Credentials** grant type.
4. Set the **OAuth Application User** to the service user from step 2, then save the record. Copy the **Client ID** and **Client Secret**.
5. Pass the values to the connector:

```
baton-servicenow --servicenow-client-id client-id --servicenow-client-secret client-secret --deployment deployment

BATON_SERVICENOW_CLIENT_ID=client-id BATON_SERVICENOW_CLIENT_SECRET=client-secret BATON_DEPLOYMENT=deployment baton-servicenow
```

The connector requests a token from `https://<deployment>.service-now.com/oauth_token.do`. ServiceNow accepts the client credentials in the request body or in a Basic Authorization header, and the connector sends them in the body. The access token lasts about 30 minutes and is refreshed automatically.

### Relevant Tables:
- `sys_user` - Users
- `sys_user_role` - Roles
- `sys_user_group` - Groups
- `sys_user_grmember` - Group membership
- `sys_user_has_role` - User roles
- `sys_group_has_role` - Group roles

# Getting Started

Along with credentials, you have to provide also ID of the deployment you are using (under environment variable `BATON_DEPLOYMENT` or CLI flag `--deployment`).

You can find it in the URL of your ServiceNow instance. For example, if your URL is `https://dev12345.service-now.com/`, your deployment ID is `dev12345`.

## brew

```
brew install conductorone/baton/baton conductorone/baton/baton-servicenow

BATON_USERNAME=username BATON_PASSWORD=password BATON_DEPLOYMENT=deployment baton-servicenow
baton resources
```

## docker

```
docker run --rm -v $(pwd):/out -e BATON_USERNAME=username BATON_PASSWORD=password BATON_DEPLOYMENT=deployment public.ecr.aws/conductorone/baton-servicenow:latest -f "/out/sync.c1z"
docker run --rm -v $(pwd):/out ghcr.io/conductorone/baton:latest -f "/out/sync.c1z" resources
```

## source

```
go install github.com/conductorone/baton/cmd/baton@main
go install github.com/conductorone/baton-servicenow/cmd/baton-servicenow@main

BATON_USERNAME=username BATON_PASSWORD=password BATON_DEPLOYMENT=deployment baton-servicenow
baton resources
```

# Data Model

`baton-servicenow` will fetch information about the following ServiceNow resources:

- Users
- Groups
- Roles

Only roles marked grantable in ServiceNow are synced.

## Capabilities

Beyond syncing, the connector supports:

- **Account provisioning** — create a ServiceNow user account. Accounts are created without a password.
- **Entitlement provisioning** — grant and revoke group membership (`sys_user_grmember`) and role membership (`sys_user_has_role`).
- **Connector actions** — `enable_user` and `disable_user`, each taking a required `userId` argument (the user's `sys_id`).
- **External ticketing** — create ServiceNow Service Catalog requests. Enabled with `--ticketing`. Use `--ticket-schema-ids` to offer a specific list of up to 100 catalog items as ticket schemas; see [Ticket schema IDs](#ticket-schema-ids).

Full account deprovisioning is not supported. Accounts can be disabled via the `disable_user` action, but must be deleted directly in ServiceNow.

See [`docs/connector.mdx`](./docs/connector.mdx) for the customer-facing setup walkthrough and the required ServiceNow permissions.

## Ticket schema IDs

`--ticket-schema-ids` takes catalog item sys_ids and offers only those items as ticket schemas, in the order given. It can't be combined with `--catalog-id` or `--category-id` and accepts at most 100 IDs. See [`docs/connector.mdx`](./docs/connector.mdx) for setup.

- Each ID is trimmed and duplicates are dropped. A valid ID contains only letters, digits, `_` and `-`; any other entry is ignored and logged as a warning.
- On the command line, `--ticket-schema-ids ""` is parsed as an empty list, so it's treated as not set and ticket schemas are discovered as usual.
- A list that contains no valid ID, including one with only blank entries such as `--ticket-schema-ids " "` or `BATON_TICKET_SCHEMA_IDS=" , "`, counts as set and offers no ticket schemas. The connector logs a warning and does not fall back to discovery.
- ServiceNow returns the same HTTP 400 (`Either Catalog Item is not valid or security constraints prevent access`) for nonexistent, inactive and access-restricted catalog items, so all of them are skipped. If every listed item is unavailable, listing ticket schemas fails.

## Custom User Fields

The connector supports syncing custom user attributes from ServiceNow. ServiceNow custom fields use the `u_` prefix (e.g., `u_type`, `u_department`). To include these fields in synced user profiles, use the `--custom-user-fields` flag or the `BATON_CUSTOM_USER_FIELDS` environment variable:

```
BATON_CUSTOM_USER_FIELDS=u_type,u_department baton-servicenow --username username --password password --deployment deployment
```

or

```
baton-servicenow --custom-user-fields u_type --custom-user-fields u_department --username username --password password --deployment deployment
```

Custom field values will appear in the user profile with their original `u_` prefixed names. Note that the service account used by the connector must have read access to any custom fields configured here (see [Prerequisites](#prerequisites)).

# Contributing, Support and Issues

We started Baton because we were tired of taking screenshots and manually building spreadsheets. We welcome contributions, and ideas, no matter how small -- our goal is to make identity and permissions sprawl less painful for everyone. If you have questions, problems, or ideas: Please open a Github Issue!

See [CONTRIBUTING.md](https://github.com/ConductorOne/baton/blob/main/CONTRIBUTING.md) for more details.

# `baton-servicenow` Command Line Usage

```
baton-servicenow

Usage:
  baton-servicenow [flags]
  baton-servicenow [command]

Available Commands:
  capabilities       Get connector capabilities
  completion         Generate the autocompletion script for the specified shell
  help               Help about any command

Flags:
      --allowed-domains strings          Limit syncing to users whose email ends with one of the specified domains ($BATON_ALLOWED_DOMAINS)
      --catalog-id string                ServiceNow catalog id to filter catalog items to ($BATON_CATALOG_ID)
      --category-id string               ServiceNow category id to filter catalog items to ($BATON_CATEGORY_ID)
      --client-id string                 The client ID used to authenticate with ConductorOne ($BATON_CLIENT_ID)
      --client-secret string             The client secret used to authenticate with ConductorOne ($BATON_CLIENT_SECRET)
      --custom-user-fields strings       Additional custom user fields to sync, must start with u_ prefix ($BATON_CUSTOM_USER_FIELDS)
      --deployment string                required: ServiceNow deployment to connect to. ($BATON_DEPLOYMENT)
  -f, --file string                      The path to the c1z file to sync with ($BATON_FILE) (default "sync.c1z")
  -h, --help                             help for baton-servicenow
      --log-format string                The output format for logs: json, console ($BATON_LOG_FORMAT) (default "json")
      --log-level string                 The log level: debug, info, warn, error ($BATON_LOG_LEVEL) (default "info")
      --password string                  Application password used to connect to the ServiceNow API with Basic auth. Must be set together with Username. Ignored if Client ID and Client Secret are also set. ($BATON_PASSWORD)
  -p, --provisioning                     This must be set in order for provisioning actions to be enabled ($BATON_PROVISIONING)
      --skip-full-sync                   This must be set to skip a full sync ($BATON_SKIP_FULL_SYNC)
      --ticket-schema-ids strings        Optional ServiceNow catalog item (ticket schema) sys_IDs to offer as ticket schemas, in the order given; at most 100. Cannot be combined with Catalog ID or Category ID. ($BATON_TICKET_SCHEMA_IDS)
      --ticketing                        This must be set to enable ticketing support ($BATON_TICKETING)
      --servicenow-client-id string      OAuth client ID of a ServiceNow inbound client-credentials application. Must be set together with Client Secret. Takes precedence over Username and Password when both are set. ($BATON_SERVICENOW_CLIENT_ID)
      --servicenow-client-secret string  OAuth client secret of a ServiceNow inbound client-credentials application. Must be set together with Client ID. Takes precedence over Username and Password when both are set. ($BATON_SERVICENOW_CLIENT_SECRET)
      --username string                  Username of administrator used to connect to the ServiceNow API with Basic auth. Must be set together with Password. Ignored if Client ID and Client Secret are also set. ($BATON_USERNAME)
  -v, --version                          version for baton-servicenow

Use "baton-servicenow [command] --help" for more information about a command.
```
