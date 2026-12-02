"""Fixtures and configurations shared by the entire test suite."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest


@pytest.fixture
def test_data_dir():
    """Returns path to test data directory."""
    return Path(__file__).parent / "data"


# ==================== Monotonic and Nonmonotonic Fixtures ====================
@pytest.fixture
def monotonic_dir(test_data_dir):
    """Returns path to monotonic data directory."""
    return test_data_dir / "monotonic"


@pytest.fixture
def nonmonotonic_dir(test_data_dir):
    """Returns path to nonmonotonic data directory."""
    return test_data_dir / "nonmonotonic"


@pytest.fixture
def monotonic_epoch():
    """Returns the name of the epoch with monotonic data."""
    return "2022-06-13T13_14_25"


@pytest.fixture
def nonmonotonic_epoch():
    """Returns the name of the epoch with nonmonotonic data."""
    return "2022-06-06T09-24-28"


@pytest.fixture
def monotonic_file(monotonic_dir, monotonic_epoch):
    """Returns path to monotonic data file."""
    return monotonic_dir / monotonic_epoch / "Patch2" / "Patch2_90_2022-06-13T12-00-00.bin"


@pytest.fixture
def nonmonotonic_file(nonmonotonic_dir, nonmonotonic_epoch):
    """Returns path to nonmonotonic data file."""
    return nonmonotonic_dir / nonmonotonic_epoch / "Patch2" / "Patch2_90_2022-06-06T13-00-00.bin"


# ========================= Pose Fixtures =========================
@pytest.fixture
def pose_dir(test_data_dir):
    """Returns path to pose data directory."""
    return test_data_dir / "pose"


@pytest.fixture
def pose_missing_config_file_dir(pose_dir):
    """Returns path to pose model directory missing the required config file."""
    return pose_dir / "missing-config-file"


@pytest.fixture
def pose_sleap_centered_instance_root_dir(pose_dir):
    """Returns path to pose SLEAP centered instance model root directory."""
    return pose_dir / "centered-instance"


@pytest.fixture
def pose_sleap_centered_instance_camera_dir(pose_sleap_centered_instance_root_dir):
    """Returns path to pose SLEAP centered instance CameraTop directory."""
    return pose_sleap_centered_instance_root_dir / "2024-02-09T16-07-32" / "CameraTop"


@pytest.fixture
def pose_sleap_topdown_root_dir(pose_dir):
    """Returns path to pose SLEAP topdown model root directory."""
    return pose_dir / "topdown"


@pytest.fixture
def pose_sleap_topdown_camera_dir(pose_sleap_topdown_root_dir):
    """Returns path to pose SLEAP topdown CameraTop directory."""
    return pose_sleap_topdown_root_dir / "2024-03-01T16-46-12" / "CameraTop"


@pytest.fixture
def pose_sleap_topdown_config_dir(pose_sleap_topdown_camera_dir):
    """Returns path to pose SLEAP topdown model directory."""
    return pose_sleap_topdown_camera_dir / "test-node1" / "topdown-multianimal-id-133"


@pytest.fixture
def pose_shared_sleap_topdown_config_dir(pose_dir):
    """Returns path to pose SLEAP topdown model directory with shared config."""
    return pose_dir / "shared-config-file"


@pytest.fixture
def pose_topdown_config_file(pose_sleap_topdown_config_dir):
    """Returns path to a SLEAP topdown model config file."""
    return pose_sleap_topdown_config_dir / "confmap_config.json"


@pytest.fixture
def pose_centered_instance_config_file(pose_sleap_centered_instance_camera_dir):
    """Returns path to a SLEAP centered instance model config file."""
    return pose_sleap_centered_instance_camera_dir / "5899248" / "confmap_config.json"


@pytest.fixture
def pose_sleap_topdown_missing_part_names_root_dir(pose_dir):
    """Returns path to root directory of pose SLEAP topdown model missing required 'part_names'."""
    return pose_dir / "missing-part-names"


@pytest.fixture
def pose_topdown_config_file_missing_part_names(pose_sleap_topdown_missing_part_names_root_dir):
    """Returns path to a SLEAP topdown model config file that is missing the required 'part_names'."""
    return (
        pose_sleap_topdown_missing_part_names_root_dir
        / "2024-03-01T16-46-12"
        / "CameraTop"
        / "test-node1"
        / "model-missing-part-names"
        / "confmap_config.json"
    )


@pytest.fixture
def pose_unsupported_config_file(tmp_path):
    """Returns path to a dummy unsupported (name does not match 'confmap_config') pose config file."""
    dummy_file = tmp_path / "dummy_config.json"
    dummy_file.write_text('{"unsupported": "config"}')
    return dummy_file


@pytest.fixture
def pose_supported_config_file_missing_required_key(tmp_path):
    """Returns path to a supported (name matches 'confmap_config') pose config file
    that is missing required key(s). In this case, it is missing 'heads'.
    """
    dummy_file = tmp_path / "confmap_config.json"
    dummy_file.write_text('{"model": {"head": {}}}')
    return dummy_file


@pytest.fixture
def pose_topdown_legacy_data_file(pose_sleap_topdown_camera_dir):
    """Returns path to a legacy (Bonsai.SLEAP0.2) topdown pose data file."""
    return (
        pose_sleap_topdown_camera_dir
        / "CameraTop_test-node1_topdown-multianimal-id-133_2024-03-02T12-00-00.bin"
    )


@pytest.fixture
def pose_topdown_data_file(pose_sleap_topdown_camera_dir):
    """Returns path to a SLEAP topdown pose data file."""
    return (
        pose_sleap_topdown_camera_dir
        / "CameraTop_202_test-node1_topdown-multianimal-id-133_2024-03-02T12-00-00.bin"
    )


@pytest.fixture
def pose_missing_config_topdown_data_file(pose_missing_config_file_dir):
    """Returns path to a SLEAP topdown pose data file with missing config."""
    return (
        pose_missing_config_file_dir
        / "CameraTop_202_test-node1_model-missing-config-file_2024-03-02T12-00-00.bin"
    )


# ========================= File Fixtures =========================
@pytest.fixture
def metadata_file(nonmonotonic_dir, nonmonotonic_epoch):
    """Returns path to metadata file."""
    return nonmonotonic_dir / nonmonotonic_epoch / "Metadata.yml"


@pytest.fixture
def metadata_json_file(test_data_dir):
    """Returns path to an experiment metadata file in the Metadata.json format."""
    return test_data_dir / "metadata" / "2025-12-02T13-45-23" / "Metadata.json"


@pytest.fixture
def video_csv_file(monotonic_dir, monotonic_epoch):
    """Returns path to a CSV file containing video metadata."""
    return monotonic_dir / monotonic_epoch / "CameraTop" / "CameraTop_2022-06-13T12-00-00.csv"


@pytest.fixture
def empty_csv_file(tmp_path):
    """Returns path to an empty CSV file."""
    empty_csv_path = tmp_path / "empty.csv"
    empty_csv_path.touch()
    return empty_csv_path


@pytest.fixture
def jsonl_file(monotonic_dir):
    """Returns path to a JSONL file."""
    return (
        monotonic_dir
        / "2024-06-19T10-55-14"
        / "Environment"
        / "Environment_ActiveConfiguration_2024-06-20T00-00-00.jsonl"
    )


@pytest.fixture
def bitmaskevent_file(monotonic_dir, monotonic_epoch):
    """Returns path to monotonic bitmask event file."""
    return monotonic_dir / monotonic_epoch / "Patch2" / "Patch2_32_2022-06-13T12-00-00.bin"


# ========================= Ephys Fixtures =========================
@pytest.fixture(params=[1.0, 0.0], ids=["seconds-one-late", "seconds-equal"])
def harpsync_file(tmp_path, request):
    """Writes a synthetic HarpSync correspondence file with a known linear source-to-Harp mapping.

    Runs twice: with the Seconds index one second later than Value.HarpTime, as recorded before
    the acquisition workflows stopped adding the protocol second twice, and with the two equal, as
    recorded since. Three trailing rows carry a missing clock measurement to exercise the reader
    `dropna`. Returns the file path and the single-row summary DataFrame the reader is expected to
    produce.
    """
    seconds_offset = request.param
    rng = np.random.default_rng(0)
    slope, intercept = 4e-9, 3.85e9
    clock = (np.sort(rng.integers(0, 900_000_000_000, size=500)) + 5_000_000_000).astype(float)
    harp = slope * clock + intercept
    frame = pd.DataFrame(
        {
            "Seconds": harp + seconds_offset,
            "Value.Clock": clock,
            "Value.HubClock": 0,
            "Value.HarpTime": harp,
        }
    )
    missing = pd.DataFrame(
        {
            "Seconds": [intercept + seconds_offset] * 3,
            "Value.Clock": [np.nan] * 3,
            "Value.HubClock": 0,
            "Value.HarpTime": intercept,
        }
    )
    file = tmp_path / "NeuropixelsV2Beta_HarpSync_2026-04-20T10-00-00.csv"
    pd.concat([frame, missing]).to_csv(file, index=False)
    expected = pd.DataFrame(
        index=[pd.Timestamp("2026-04-20 10:00:00", tz="UTC")],
        data={
            "clock_start": clock[0],
            "clock_end": clock[-1],
            "harp_start": harp[0],
            "harp_end": harp[-1],
            "n_samples": 500,
            "slope": slope,
            "intercept": intercept,
            "r2": 1.0,
        },
    )
    return file, expected


@pytest.fixture
def harpsync_real_file(test_data_dir):
    """Returns the path to the recorded HarpSync correspondence file used for the accuracy check."""
    return test_data_dir / "ephys" / "NeuropixelsV2_HarpSync_2026-06-28T100000Z.csv"
