"""Testing helper functions used in fixtures and tests."""

from __future__ import annotations

import logging
import os
import pathlib
import shutil
import time
import typing
import unittest.mock

import defusedxml.ElementTree as DefusedET
import docker
import docker.errors
import requests

import xnat4tests

import xmigrate
import xmigrate.db
import xmigrate.migration

if typing.TYPE_CHECKING:
    import xml.etree.ElementTree as ET
    from typing import Any

    import xnat

logger = logging.getLogger(__name__)

DOCKER_LOCATION = pathlib.Path(__file__).parents[1] / "docker-src"

XNAT_TEST_VERSIONS: dict[str, dict[str, str]] = {
    "1.9": {
        "TOMCAT_TAG": "9-jre8-temurin-noble",
        "XNAT_WAR_REPO": "NrgXnat/xnat-web",
        "XNAT_VERSION": "1.9.3.10",
        "XNAT_CS_PLUGIN_VERSION": "3.8.2",
        "XNAT_BATCH_LAUNCH_PLUGIN_VERSION": "0.9.0",
        "XNAT_OHIF_VIEWER_VERSION": "3.7.2",
        "XNAT_OHIF_VIEWER_JAR": "ohif-viewer-3.7.2.jar",
    },
    "1.10": {
        "TOMCAT_TAG": "9-jre21-temurin-noble",
        "XNAT_WAR_REPO": "NrgXnat/xnat",
        "XNAT_VERSION": "1.10.3",
        "XNAT_CS_PLUGIN_VERSION": "3.9.0",
        "XNAT_BATCH_LAUNCH_PLUGIN_VERSION": "0.9.0",
        "XNAT_OHIF_VIEWER_VERSION": "3.8.0",
        "XNAT_OHIF_VIEWER_JAR": "ohif-viewer-3.8.0-fat.jar",
    },
}

# Select the XNAT version with the XNAT_TEST_VERSION environment variable
XNAT_TEST_VERSION = os.getenv("XNAT_TEST_VERSION", "1.10")
if XNAT_TEST_VERSION not in XNAT_TEST_VERSIONS:
    msg = f"XNAT_TEST_VERSION must be one of {sorted(XNAT_TEST_VERSIONS)}, not {XNAT_TEST_VERSION!r}"
    raise ValueError(msg)

# Each version gets its own image tag, so switching versions never reuses the wrong image
XNAT_TEST_IMAGE = f"xnat4tests:{XNAT_TEST_VERSION}"


def delete_data(
    session: xnat.XNATSession,
    destination_xnat_root_dir: pathlib.Path,
) -> None:
    """
    Fixture calls this function.

    Deletes all subject data (projects can't be deleted if re-running tests with same container).
    Also, deletes metadata folder.

    Parameters
    ----------
    session
        The xnatpy sessions.

    """
    for project in session.projects:
        for subject in project.subjects.values():
            if project.id != "OPENNEURO_T1W" or subject.label != "dummydicomsubject":
                session.delete(
                    path=f"/data/projects/{project.id}/subjects/{subject.label}",
                    query={"removeFiles": "True"},
                )
        project.subjects.clearcache()

    archive_path = destination_xnat_root_dir / "archive"

    if archive_path.exists():
        for project in archive_path.iterdir():
            if project.is_dir():
                shutil.rmtree(project)

    metadata_folder = xmigrate.db.BASE_OUTPUT_DIR / "localhost"
    if metadata_folder.exists():
        shutil.rmtree(str(metadata_folder))

    db_file = xmigrate.db.DB_PATH
    db_file.unlink(missing_ok=True)


def get_roles(connection: xnat.BaseXNATSession, username: str) -> list[str]:
    """
    Get the roles of a user on an XNAT instance.

    Parameters
    ----------
    connection
        The XNAT session to use for the request.
    username
        The username of the user.

    Returns
    -------
        The list of roles assigned to the user.

    """
    return connection.get(f"/xapi/users/{username}/roles").json()


def get_usernames(connection: xnat.BaseXNATSession) -> list[str]:
    """
    Get the usernames of all users on an XNAT instance.

    Parameters
    ----------
    connection
        The XNAT session to use for the request.

    Returns
    -------
        The list of usernames of all users on the XNAT instance.

    """
    profiles = connection.get("/xapi/users/profiles", format="json").json()
    return [p["username"] for p in profiles]


def get_xml(session: xnat.XNATSession, uri: str) -> ET.Element:
    """
    Retrieve the XML representation of an XNAT item.

    Parameters
    ----------
    uri
        The URI of the XNAT item.

    Returns
    -------
        The root XML element of the item.

    """
    response = session.get(
        uri,
        query=dict(format="xml"),  # noqa: C408
    )
    response.raise_for_status()
    return DefusedET.fromstring(response.text)


def make_connection(datatypes: list[str]) -> unittest.mock.MagicMock:
    """
    Create a mock XNAT connection returning the given datatype element names.

    Parameters
    ----------
    datatypes
        The list of datatype element names to be returned by the mock connection.


    Returns
    -------
        A mock XNAT connection.

    """
    conn = unittest.mock.MagicMock(spec_set=["get"])
    conn.get.return_value.json.return_value = [{"elementName": dt} for dt in datatypes]
    return conn


def make_mapper() -> xmigrate.XMLMapper:
    """
    Create an XMLMapper instance with the given source and destination project information.

    Returns
    -------
        An instance of XMLMapper initialised with the given project information.

    """
    source = xmigrate.ProjectInfo(
        archive_path="/archive/src",
        id="src_proj",
        project_name="Source Project",
        rsync_path="/rsync/src",
        secondary_id="src_secondary",
    )
    destination = xmigrate.ProjectInfo(
        archive_path="/archive/dst",
        id="dst_proj",
        project_name="Destination Project",
        rsync_path="/rsync/dst",
        secondary_id="dst_secondary",
    )
    return xmigrate.XMLMapper(source=source, destination=destination)


def seed_user(
    connection: xnat.BaseXNATSession,
    username: str,
    userid: str = "1",
    email: str = "test@example.com",
    roles: tuple[str, ...] = ("user",),
) -> dict[str, Any]:
    """
    Create a user directly on an XNAT instance via REST.

    Parameters
    ----------
    connection
        The XNAT session to use for the request.
    username
        The username of the user to create.
    email
        The email of the user to create.
    roles
        The roles to assign to the user.

    Returns
    -------
        The updated profile dictionary.

    """
    profile = {
        "email": email,
        "enabled": True,
        "id": userid,
        "firstName": "Test",
        "lastName": "User",
        "username": username,
        "verified": True,
    }
    existing = [p["username"] for p in connection.get("/xapi/users/profiles", format="json").json()]
    if username in existing:
        connection.put(
            f"/xapi/users/{username}",
            json=profile,
            accepted_status=[200, 201, 304],
        )
    else:
        connection.post("/xapi/users", json=profile)
    for role in roles:
        connection.put(
            f"/xapi/users/{username}/roles/{role}",
            accepted_status=[200, 201, 304],
        )
    return profile


def setup_docker_image(config: xnat4tests.Config) -> None:
    """
    Set up the custom Docker image for the XNAT instance.

    Parameters
    ----------
    config
        An xnat4tests.Config object containing the configuration for the Docker image.

    """
    dc = docker.from_env()
    dc.images.build(
        path=str(DOCKER_LOCATION),
        tag=config.docker_image,
        buildargs=XNAT_TEST_VERSIONS[XNAT_TEST_VERSION],
        rm=True,
        forcerm=True,
    )


def remove_outdated_container(
    config: xnat4tests.Config,
    required_ports: tuple[str, ...] = (),
    timeout: int = 60,
) -> None:
    """
    Remove an existing XNAT container if it can't be reused, and wait until it has gone.

    A container is outdated if it was created from an older image or doesn't publish all
    `required_ports`. Removing it here avoids a race in `xnat4tests.start_xnat`, which stops
    the container and then tries to create a new one with the same name before Docker has
    finished auto-removing the old one.

    Parameters
    ----------
    config
        The xnat4tests config for the container.
    required_ports
        Container ports, such as "5432/tcp", that must be published for the container to be reused.
    timeout
        Seconds to wait for the container to be removed.

    """
    dc = docker.from_env()
    try:
        container = dc.containers.get(config.docker_container)
    except docker.errors.NotFound:
        return

    image = dc.images.get(config.docker_image)
    published_ports = container.attrs["HostConfig"].get("PortBindings") or {}
    is_current = container.image.id == image.id and all(port in published_ports for port in required_ports)
    if is_current:
        return

    logger.info("Removing outdated container %s", config.docker_container)
    try:
        container.remove(force=True)
    except docker.errors.NotFound:
        return
    except docker.errors.APIError as e:
        # Docker may already be auto-removing the container
        logger.info("Could not remove %s, waiting for it to go: %s", config.docker_container, e)

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            dc.containers.get(config.docker_container)
        except docker.errors.NotFound:
            return
        time.sleep(1)

    msg = f"Container {config.docker_container} was not removed within {timeout} seconds"
    raise RuntimeError(msg)


def wait_for_connection(config: xnat4tests.Config, max_retries: int = 30) -> xnat.BaseXNATSession:
    """
    Wait for XNAT to become available.

    Tries up to `max_retries` times to connect to XNAT, with a 1 second wait between attempts.
    """
    for attempt in range(1, max_retries + 1):
        try:
            conn = xnat4tests.connect(config)
        except (requests.ReadTimeout, requests.ConnectionError) as e:
            msg = f"[{attempt}] Connection failed, will retry: {e}"
            logger.info(msg)
            time.sleep(1)
        else:
            msg = f"Connected to XNAT at {config.xnat_uri}"
            logger.info(msg)
            return conn

    msg = f"Could not connect to XNAT after {max_retries} attempts"
    raise RuntimeError(msg)


def wait_for_datatypes(conn: xnat.BaseXNATSession, max_retries: int = 30) -> xnat.BaseXNATSession:
    """
    Wait for datatypes to be ready in XNAT.

    Checks up to `max_retries` times whether the datatypes are available, with a 1 second wait between attempts.
    """
    for attempt in range(1, max_retries + 1):
        try:
            datatypes = conn.get("/xapi/schemas/datatypes").json()
        except (requests.RequestException, ValueError) as e:
            msg = f"[{attempt}] Datatypes request failed, retrying: {e}"
            logger.info(msg)
            time.sleep(1)
            continue

        if len(datatypes) == 0:
            msg = f"[{attempt}] Datatypes not ready yet"
            logger.info(msg)
            time.sleep(1)
            continue

        msg = f"[{attempt}] Datatypes ready"
        logger.info(msg)
        return conn

    conn.disconnect()
    msg = f"XNAT never became ready after {max_retries} attempts"
    raise RuntimeError(msg)
