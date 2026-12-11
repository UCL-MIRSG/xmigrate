"""Tests for the xmigrate CLI."""

import pathlib
import shutil
import typing

import pytest

import xnat

from xmigrate import db as xdb
from xmigrate.cli import app


@pytest.mark.usefixtures("destination_connection")
class TestMigration:
    """Test the migration of projects from source to destination XNAT."""

    @pytest.fixture(scope="class")
    def setup(
        self,
        tmp_path_factory: pytest.TempPathFactory,
        source_connection: xnat.BaseXNATSession,
        xnat_root_dirs: dict[str, pathlib.Path],
    ) -> typing.Generator:
        """
        Prepare for the migration tests.

        Set up the config and credentials for the CLI.
        Share a subject between an Owner and Shared project in the source XNAT.
        Run the migration.
        """
        # Configuration and credentials
        mpatch = pytest.MonkeyPatch()
        configs_path = pathlib.Path(__file__).parent / "configs"
        tmp_path = tmp_path_factory.mktemp("migration_run")

        xmigrate_config = configs_path / "test_migrate.toml"
        xmigrate_secrets = configs_path / "test_migrate_secrets.toml"
        shutil.copy(xmigrate_config, tmp_path / "xmigrate.toml")
        shutil.copy(xmigrate_secrets, tmp_path / "secrets.toml")
        mpatch.chdir(tmp_path)

        netrc_path = (configs_path / "test-netrc").as_posix()
        mpatch.setenv("NETRC", netrc_path)

        # Share a subject between an Owner and Shared project in the source XNAT
        owner = source_connection.projects["dummydicomproject"]
        subject = owner.subjects[0]
        shared = source_connection.projects["OPENNEURO_T1W"]
        subject_uri = f"/data/projects/{owner.id}/subjects/{subject.id}"
        # The subject is already shared if the source container was kept from a previous run
        # (XNAT4TEST_KEEP_INSTANCE), and sharing it again returns 409 Conflict
        subject_projects = source_connection.get_json(f"{subject_uri}/projects")["ResultSet"]["Result"]
        if shared.id not in {project["ID"] for project in subject_projects}:
            source_connection.put(f"{subject_uri}/projects/{shared.id}", data={"label": subject.label})

        # Run the migration
        app(
            [
                "migrate",
                "--source_rsync",
                (xnat_root_dirs["source"] / "archive").as_posix(),
                "--destination_rsync",
                (xnat_root_dirs["destination"] / "archive").as_posix(),
            ],
        )

        yield tmp_path
        mpatch.undo()

    @pytest.mark.usefixtures("setup")
    def test_projects_match(
        self,
        source_connection: xnat.BaseXNATSession,
        destination_connection: xnat.BaseXNATSession,
    ) -> None:
        """Test that the project IDs in the source and destination XNAT match."""
        source_ids = [project.id for project in source_connection.projects]
        destination_ids = [project.id for project in destination_connection.projects]
        assert source_ids == destination_ids

        source_secondary_ids = [project.secondary_id for project in source_connection.projects]
        destination_secondary_ids = [project.secondary_id for project in destination_connection.projects]
        assert source_secondary_ids == destination_secondary_ids

    @pytest.mark.usefixtures("setup")
    def test_subjects_match(
        self,
        source_connection: xnat.BaseXNATSession,
        destination_connection: xnat.BaseXNATSession,
    ) -> None:
        """
        Test that the same subjects exist in the same projects in the source and destination XNAT.

        Subjects are compared by label because the destination assigns its own subject IDs. These
        only match the source IDs on a fresh destination, not one kept with XNAT4TEST_KEEP_INSTANCE.
        """
        source_subjects = sorted((subject.parent.id, subject.label) for subject in source_connection.subjects)
        destination_subjects = sorted((subject.parent.id, subject.label) for subject in destination_connection.subjects)
        assert source_subjects == destination_subjects

    @pytest.mark.usefixtures("setup")
    def test_experiments_match(
        self,
        source_connection: xnat.BaseXNATSession,
        destination_connection: xnat.BaseXNATSession,
    ) -> None:
        """
        Test that the same experiments exist under the same subjects in the source and destination XNAT.

        Experiments are compared by label because the destination assigns its own experiment IDs
        (see test_subjects_match).
        """
        source_experiments = sorted(
            (experiment.project, experiment.parent.label, experiment.label)
            for experiment in source_connection.experiments
        )
        destination_experiments = sorted(
            (experiment.project, experiment.parent.label, experiment.label)
            for experiment in destination_connection.experiments
        )
        assert source_experiments == destination_experiments

    @pytest.mark.parametrize(
        "experiment_id",
        ["dummydicomsession", "subject01_MR01", "subject02_MR01"],
    )
    @pytest.mark.usefixtures("setup")
    def test_scans_match(
        self,
        source_connection: xnat.BaseXNATSession,
        destination_connection: xnat.BaseXNATSession,
        experiment_id: str,
    ) -> None:
        """Test that the scan IDs in the source and destination XNAT match."""
        source_experiment = source_connection.experiments[experiment_id]
        source_scans = [scan.id for scan in source_experiment.scans]

        destination_experiment = destination_connection.experiments[experiment_id]
        destination_scans = [scan.id for scan in destination_experiment.scans]

        assert source_scans == destination_scans

    @pytest.mark.parametrize(
        ("project_id", "experiment_id", "number_of_files"),
        [
            ("dummydicomproject", "dummydicomsession", 4335),
            ("OPENNEURO_T1W", "subject01_MR01", 3),
            ("OPENNEURO_T1W", "subject02_MR01", 3),
        ],
    )
    @pytest.mark.usefixtures("setup")
    def test_files_match(
        self,
        xnat_root_dirs: dict[str, pathlib.Path],
        project_id: str,
        experiment_id: str,
        number_of_files: int,
    ) -> None:
        """Test that the files in the source and destination XNAT match for a given experiment."""
        source_directory = xnat_root_dirs["source"] / "archive" / project_id / "arc001" / experiment_id / "SCANS"
        destination_directory = (
            xnat_root_dirs["destination"] / "archive" / project_id / "arc001" / experiment_id / "SCANS"
        )

        source_files = {f.relative_to(source_directory) for f in source_directory.rglob("*") if f.is_file()}
        destination_files = {
            f.relative_to(destination_directory) for f in destination_directory.rglob("*") if f.is_file()
        }

        assert len(source_files) == number_of_files
        assert len(destination_files) == number_of_files
        assert source_files == destination_files

    @pytest.mark.parametrize(
        ("subject_id", "number_of_projects", "owner"),
        [
            ("dummydicomsubject", 2, "dummydicomproject"),
            ("subject01", 1, "OPENNEURO_T1W"),
            ("subject02", 1, "OPENNEURO_T1W"),
        ],
    )
    @pytest.mark.usefixtures("setup")
    def test_sharing(
        self,
        destination_connection: xnat.BaseXNATSession,
        subject_id: str,
        number_of_projects: int,
        owner: str,
    ) -> None:
        """Check subjects are shared correctly in the destination XNAT."""
        subject_uri = destination_connection.subjects[subject_id].uri
        sharing_uri = f"{subject_uri}/projects/"
        response = destination_connection.get(sharing_uri, format="json")
        projects = response.json()["ResultSet"]["Result"]

        assert len(projects) == number_of_projects
        assert destination_connection.subjects[subject_id].parent.id == owner

    @pytest.mark.parametrize(
        ("project_id"),
        [("dummydicomproject"), ("OPENNEURO_T1W")],
    )
    @pytest.mark.parametrize(
        "resource",
        ["subjects", "experiments"],
    )
    @pytest.mark.usefixtures("setup")
    def test_metadata(
        self,
        source_connection: xnat.BaseXNATSession,
        destination_connection: xnat.BaseXNATSession,
        project_id: str,
        resource: str,
    ) -> None:
        """Check subject metadata is migrated correctly in the destination XNAT."""
        params = {"columns": "project,ID,label,insert_user,insert_date,last_modified", "format": "json"}

        source_response = source_connection.get(f"/data/projects/{project_id}/{resource}", query=params)
        source_result = source_response.json()["ResultSet"]["Result"]

        destination_response = destination_connection.get(f"/data/projects/{project_id}/{resource}", query=params)
        destination_result = destination_response.json()["ResultSet"]["Result"]

        # IDs (and URIs, which contain them) are assigned by the destination XNAT, so they only match
        # the source on a fresh destination (see test_subjects_match). Experiment listings repeat the
        # ID in an extra column. Everything else should be migrated unchanged.
        assigned_fields = {"ID", "URI", "xnat:subjectassessordata/id"}

        def migrated_fields(result: list[dict]) -> set[frozenset]:
            # Results are returned in an arbitrary order, so compare them as sets of frozensets
            return {frozenset((k, v) for k, v in d.items() if k not in assigned_fields) for d in result}

        assert migrated_fields(source_result) == migrated_fields(destination_result)

    @pytest.mark.usefixtures("setup")
    def test_destination_postgres_attached_with_ssl(
        self,
        setup: pathlib.Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Test that DuckDB can attach to the destination Postgres DB over SSL."""
        monkeypatch.chdir(setup)

        conn = xdb.create_connection(":memory:")
        try:
            xdb.attach_destination_database(conn)
            result = conn.execute("SELECT COUNT(*) FROM destination.public.xnat_projectdata").fetchone()
            assert result[0] > 0
        finally:
            conn.close()

    def test_log_files(self, setup: pathlib.Path) -> None:
        """Check migration log file is created and records completion."""
        log_file = setup / "logs" / "migrate.log"

        assert log_file.is_file()

        log_text = log_file.read_text()
        assert "Migration run finished." in log_text
