from unittest.mock import patch

from cryptography.fernet import Fernet

from datanika.models.connection import ConnectionType
from datanika.models.user import Organization
from datanika.services.backup_service import REDACTED, BackupService
from datanika.services.connection_service import ConnectionService
from datanika.services.encryption import EncryptionService
from datanika.services.upload_service import UploadService
from tests.factories import make_org_admin


def test_overwrite_restored_connection_passes_connection_test(db_session):
    encryption = EncryptionService(Fernet.generate_key().decode())
    connections = ConnectionService(encryption)
    org = Organization(name="Restore test", slug="restore-verdict-test")
    db_session.add(org)
    db_session.flush()
    actor = make_org_admin(db_session, org.id)
    original = connections.create_connection(
        db_session,
        org.id,
        "Warehouse",
        ConnectionType.POSTGRES,
        {"host": "old", "password": "retained-secret"},
        actor_user_id=actor,
    )
    backup = {
        "version": BackupService.export_backup(db_session, org.id, encryption, actor_user_id=actor)[
            "version"
        ],
        "connections": [
            {
                "name": "Warehouse",
                "connection_type": "postgres",
                "config": {"host": "new", "password": REDACTED},
                "freshness_config": None,
            }
        ],
    }
    BackupService.import_backup(
        db_session,
        org.id,
        encryption,
        connections,
        UploadService(connections),
        backup,
        {("connection", "Warehouse"): "overwrite"},
        actor_user_id=actor,
    )
    restored = connections.get_connection(db_session, org.id, original.id)
    config = encryption.decrypt(restored.config_encrypted)

    def connector_response(config, connection_type):
        valid = connection_type == ConnectionType.POSTGRES and config == {
            "host": "new",
            "password": "retained-secret",
        }
        return valid, "connected" if valid else "authentication failed"

    with patch.object(ConnectionService, "_test_sql_connection", side_effect=connector_response):
        assert ConnectionService.test_connection(config, restored.connection_type) == (
            True,
            "connected",
        )
