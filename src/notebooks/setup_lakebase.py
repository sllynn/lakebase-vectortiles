"""
Lakebase Setup Script

Creates a Lakebase (Postgres) project with PostGIS enabled,
a database, and verifies connectivity.

Uses the Databricks SDK throughout. Run locally with:
    DATABRICKS_CONFIG_PROFILE=brickcon python src/notebooks/setup_lakebase.py
"""

import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import (
    Database,
    DatabaseDatabaseSpec,
    EndpointGroupSpec,
    InitialEndpointSpec,
    Project,
    ProjectSpec,
    Role,
    RoleAuthMethod,
    RoleIdentityType,
    RoleMembershipRole,
    RoleRoleSpec,
)

PROJECT_ID = "landparcels"
DATABASE_ID = "spatial"

w = WorkspaceClient()


def get_or_create_project():
    """Create the Lakebase project if it doesn't exist."""
    for p in w.postgres.list_projects():
        if p.name and p.name.endswith(f"/{PROJECT_ID}"):
            print(f"Project already exists: {p.name}")
            return p

    print("Creating Lakebase project...")
    op = w.postgres.create_project(
        project=Project(
            spec=ProjectSpec(display_name="Land Parcels"),
            initial_endpoint_spec=InitialEndpointSpec(
                group=EndpointGroupSpec(min=1, max=1),
            ),
        ),
        project_id=PROJECT_ID,
    )
    result = op.wait()
    print(f"Project created: {result.name}")
    return result


def get_branch_and_role(project_name: str):
    """Find the default branch and its role."""
    branches = list(w.postgres.list_branches(parent=project_name))
    branch = branches[0]
    print(f"Branch: {branch.name}")

    roles = list(w.postgres.list_roles(parent=branch.name))
    role = roles[0]
    print(f"Role: {role.name}")

    return branch, role


def get_endpoint(branch_name: str):
    """Find the primary endpoint."""
    endpoints = list(w.postgres.list_endpoints(parent=branch_name))
    endpoint = endpoints[0]
    print(f"Endpoint: {endpoint.name} ({endpoint.status.hosts.host})")
    return endpoint


def get_or_create_database(branch_name: str, role_name: str):
    """Create the spatial database."""
    # Check if it already exists
    try:
        db = w.postgres.get_database(f"{branch_name}/databases/{DATABASE_ID}")
        print(f"Database already exists: {db.name}")
        return db
    except Exception:
        pass

    print("Creating database...")
    op = w.postgres.create_database(
        parent=branch_name,
        database=Database(
            spec=DatabaseDatabaseSpec(
                postgres_database=DATABASE_ID,
                role=role_name,
            ),
        ),
        database_id=DATABASE_ID,
    )
    while not op.done:
        time.sleep(2)
        op = w.postgres.get_operation(op.name)
    print(f"Database created: {DATABASE_ID}")
    return op


def enable_postgis(endpoint, endpoint_name: str):
    """Enable PostGIS extension via SQL."""
    import psycopg

    host = endpoint.status.hosts.host
    print(f"Generating credential for {host}...")
    cred = w.postgres.generate_database_credential(endpoint=endpoint_name)

    # Get the postgres username from the role
    role = w.postgres.list_roles(parent=endpoint_name.rsplit("/endpoints/", 1)[0])
    pg_user = next(r for r in role).status.postgres_role

    conninfo = (
        f"host={host} port=5432 "
        f"dbname={DATABASE_ID} "
        f"user={pg_user} password={cred.token} "
        f"sslmode=require"
    )
    with psycopg.connect(conninfo) as conn:
        conn.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
        conn.commit()
        version = conn.execute("SELECT PostGIS_Version();").fetchone()
        print(f"PostGIS enabled: {version[0]}")


def grant_app_access(branch_name: str, endpoint, app_name: str = "landparcels-app-dev"):
    """Create a Lakebase role for the app's service principal and grant table access."""
    import psycopg

    # Find the app and its service principal
    try:
        app = w.apps.get(app_name)
    except Exception:
        print(f"App '{app_name}' not found, skipping SP role creation")
        return

    sp_app_id = app.service_principal_client_id
    role_id = f"app-{app_name}"

    # Check if role already exists
    existing_roles = list(w.postgres.list_roles(parent=branch_name))
    for r in existing_roles:
        if r.status and r.status.postgres_role == sp_app_id:
            print(f"Role already exists for app SP: {r.name}")
            break
    else:
        print(f"Creating Lakebase role for app SP {sp_app_id}...")
        op = w.postgres.create_role(
            parent=branch_name,
            role=Role(
                spec=RoleRoleSpec(
                    auth_method=RoleAuthMethod.LAKEBASE_OAUTH_V1,
                    identity_type=RoleIdentityType.SERVICE_PRINCIPAL,
                    membership_roles=[RoleMembershipRole.DATABRICKS_SUPERUSER],
                    postgres_role=sp_app_id,
                ),
            ),
            role_id=role_id,
        )
        while not op.done:
            time.sleep(2)
            op = w.postgres.get_operation(op.name)
        print(f"Role created for app SP")

    # Grant table access
    host = endpoint.status.hosts.host
    cred = w.postgres.generate_database_credential(endpoint=endpoint.name)
    roles = list(w.postgres.list_roles(parent=branch_name))
    my_role = next(r for r in roles if r.status.identity_type == RoleIdentityType.USER)
    pg_user = my_role.status.postgres_role

    conninfo = (
        f"host={host} port=5432 "
        f"dbname={DATABASE_ID} "
        f"user={pg_user} password={cred.token} "
        f"sslmode=require"
    )
    quoted_sp = f'"{sp_app_id}"'
    with psycopg.connect(conninfo) as conn:
        conn.execute(f"GRANT USAGE ON SCHEMA public TO {quoted_sp};")
        conn.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {quoted_sp};")
        conn.execute(
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {quoted_sp};"
        )
        conn.commit()
    print(f"Table permissions granted to app SP")


def main():
    project = get_or_create_project()
    branch, role = get_branch_and_role(project.name)
    endpoint = get_endpoint(branch.name)
    get_or_create_database(branch.name, role.name)
    enable_postgis(endpoint, endpoint.name)
    grant_app_access(branch.name, endpoint)
    print("\nLakebase setup complete.")


if __name__ == "__main__":
    main()
