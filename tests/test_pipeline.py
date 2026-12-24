"""The three applications in order (landing, transformation, metric) on invented trips."""

import random
from datetime import datetime, timedelta

import pytest
from landing_phase.constants.storage import ProtocolType as LandingProtocol
from landing_phase.infrastructure.api.local_notifications import (
    LocalNotifications as LandingNotifications,
)
from landing_phase.infrastructure.storage.input_storage import (
    InputFileStorage as LandingInput,
)
from landing_phase.infrastructure.storage.output_storage import OutputFileStorage
from landing_phase.use_cases.transform_use_case import TransformUseCase as Landing
from mean_trips.infrastructure.repositories.trips_weekly_metric_sql_repository import (
    TripWeeklyMetricSQLRepository,
)
from pandas import DataFrame, Timestamp, read_sql
from sqlalchemy import create_engine
from transformation_phase.constants.storage import ProtocolType
from transformation_phase.domain.entities.log_data import LogData
from transformation_phase.infrastructure.api.cluster_api import ClusterClassificationAPI
from transformation_phase.infrastructure.api.local_notifications import (
    LocalNotifications,
)
from transformation_phase.infrastructure.storage.input_storage import InputFileStorage
from transformation_phase.infrastructure.storage.sql_batch_log_storage import (
    SQLBatchLogStorage,
)
from transformation_phase.infrastructure.storage.sql_output_storage import (
    SQLTripsOutputStorage,
)
from transformation_phase.use_cases.clasify_use_case import ClassifyUseCase
from transformation_phase.use_cases.transform_use_case import TransformUseCase

CENTERS = {"Prague": (14.4, 50.07), "Hamburg": (10.0, 53.55)}
HAMBURG = {"min_lat": 53.4, "max_lat": 53.7, "min_lon": 9.5, "max_lon": 10.2}
START = datetime(2018, 5, 7)


@pytest.fixture
def engine(tmp_path):
    engine = create_engine(f"sqlite:///{(tmp_path / 'processed.db').as_posix()}")
    yield engine
    engine.dispose()


@pytest.fixture
def bucket(tmp_path):
    rng = random.Random(7)

    def point(region):
        lon, lat = CENTERS[region]
        return f"POINT ({lon + rng.uniform(-0.1, 0.1)} {lat + rng.uniform(-0.1, 0.1)})"

    rows = []
    for _ in range(300):
        region = rng.choice(list(CENTERS))
        rows.append(
            {
                "region": region,
                "origin_coord": point(region),
                "destination_coord": point(region),
                "datetime": START + timedelta(seconds=rng.randrange(7 * 86400)),
                "datasource": rng.choice(["funny_car", "baba_car"]),
            }
        )
    (tmp_path / "landing").mkdir()
    DataFrame(rows).to_csv(tmp_path / "landing" / "trips.csv", index=False)
    return str(tmp_path)


def run_pipeline(bucket, engine):
    Landing(
        input_storage=LandingInput(protocol=LandingProtocol.LOCAL),
        output_storage=OutputFileStorage(bucket, LandingProtocol.LOCAL),
        notifications_api=LandingNotifications(),
    ).transform(bucket, "trips.csv")
    classify = ClassifyUseCase(
        input_storage=InputFileStorage(protocol=ProtocolType.LOCAL),
        clustering_api=ClusterClassificationAPI(),
        notifications_api=LocalNotifications(),
    )
    transform = TransformUseCase(
        output_storage=SQLTripsOutputStorage(engine),
        log_storage=SQLBatchLogStorage(engine),
        notifications_api=LocalNotifications(),
    )
    for output_file in classify.classify(bucket, "source=trips_transformed"):
        transform.transform(output_file)


def test_trips_go_from_csv_to_the_weekly_metric(bucket, engine):
    run_pipeline(bucket, engine)
    trips = read_sql("SELECT * FROM trips", engine, parse_dates=["datetime"])

    assert set(trips["region"]) == set(CENTERS)
    assert trips["datetime"].min() >= Timestamp(START)
    assert trips["datetime"].max() < Timestamp(START + timedelta(days=7))
    for region, (lon, lat) in CENTERS.items():
        rows = trips[trips["region"] == region]
        assert rows["origin_lon"].between(lon - 0.1, lon + 0.1).all()
        assert rows["destination_lat"].between(lat - 0.1, lat + 0.1).all()

    repository = TripWeeklyMetricSQLRepository(engine)
    metric = repository.find({"region": "Hamburg", **HAMBURG})
    assert metric["trips"] == (trips["region"] == "Hamburg").sum()  # one week of data


def test_region_is_a_value_and_not_part_of_the_query(bucket, engine):
    run_pipeline(bucket, engine)
    repository = TripWeeklyMetricSQLRepository(engine)
    assert repository.find({"region": "x' or '1'='1", **HAMBURG})["trips"] is None


def test_batch_log_refuses_duplicates_and_deletes(engine):
    log = SQLBatchLogStorage(engine)
    entry = LogData(batch_hash="a" * 32, source="trips")
    assert log.create(entry) == entry
    assert log.find(entry) == entry
    with pytest.raises(ValueError, match="already exists"):
        log.create(entry)
    assert log.delete(entry) is True
    assert log.delete(entry) is False
    with pytest.raises(ValueError, match="not found"):
        log.find(entry)
