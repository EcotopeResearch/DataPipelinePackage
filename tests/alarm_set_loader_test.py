import pytest
from unittest.mock import MagicMock
from datetime import datetime
import numpy as np
import pandas as pd
from ecopipeline.load import AlarmSetLoader
from ecopipeline.event_tracking.Alarm import Alarm


def _make_df():
    # BALVALV: one alarm with 3 fields; SOOSCHD: one alarm, one field with two attributes
    return pd.DataFrame([
        ['BALVALV', 'PowerIn_SwingTank1;PowerIn_SwingTank2;PowerIn_Total', 'PowerIn_Total', 'totalpower', 50.0, np.nan, np.nan],
        ['BALVALV', 'PowerIn_SwingTank1;PowerIn_SwingTank2;PowerIn_Total', 'PowerIn_SwingTank1', 'er_pow', np.nan, np.nan, np.nan],
        ['BALVALV', 'PowerIn_SwingTank1;PowerIn_SwingTank2;PowerIn_Total', 'PowerIn_SwingTank2', 'er_pow', np.nan, np.nan, np.nan],
        ['SOOSCHD', 'PowerIn_HPWH', 'PowerIn_HPWH', 'loadUp', 1.0, np.nan, np.nan],
        ['SOOSCHD', 'PowerIn_HPWH', 'PowerIn_HPWH', 'shed', 0.0, np.nan, np.nan],
    ], columns=Alarm.ALARM_SET_COLUMNS)


def _make_config(existing_rows=None):
    configMock = MagicMock()
    cursor_mock = MagicMock()
    con_mock = MagicMock()
    cursor_mock.fetchall.return_value = existing_rows or []
    cursor_mock.lastrowid = 100
    configMock.connect_siteConfig_db.return_value = (con_mock, cursor_mock)
    configMock.get_site_name.return_value = 'test_site'
    return configMock, cursor_mock, con_mock


def _queries(cursor_mock, prefix):
    return [c for c in cursor_mock.execute.call_args_list if c[0][0].startswith(prefix)]


def test_load_database_empty_df():
    configMock = MagicMock()
    assert AlarmSetLoader().load_database(configMock, pd.DataFrame()) is True
    configMock.connect_siteConfig_db.assert_not_called()


def test_load_database_missing_columns():
    bad_df = pd.DataFrame({'alarm_type': ['BALVALV']})
    with pytest.raises(Exception, match="alarm_set_df is missing required columns"):
        AlarmSetLoader().load_database(MagicMock(), bad_df)


def test_load_database_inserts_new_alarms_and_fields():
    configMock, cursor_mock, con_mock = _make_config()

    assert AlarmSetLoader().load_database(configMock, _make_df()) is True

    alarm_inserts = _queries(cursor_mock, "INSERT INTO alarms")
    assert [(c[0][1][0], c[0][1][1], c[0][1][3]) for c in alarm_inserts] == [
        ('test_site', 'BALVALV', 'automated'),
        ('test_site', 'SOOSCHD', 'automated'),
    ]
    field_upserts = _queries(cursor_mock, "INSERT INTO alarm_field")
    assert len(field_upserts) == 5
    assert "ON DUPLICATE KEY UPDATE" in field_upserts[0][0][0]
    assert "updated_at = VALUES(updated_at)" in field_upserts[0][0][0]
    # NaN range params are sent as None
    assert field_upserts[0][0][1][:6] == (100, 'PowerIn_Total', 'totalpower', 50.0, None, None)
    assert field_upserts[0][0][1][7] == 'automated'
    # every row of one upload shares the same updated_at
    timestamps = {c[0][1][2] for c in alarm_inserts} | {c[0][1][6] for c in field_upserts}
    assert len(timestamps) == 1 and isinstance(timestamps.pop(), datetime)
    assert [c[0][1][2] for c in field_upserts[3:]] == ['loadUp', 'shed']
    con_mock.commit.assert_called_once()
    con_mock.rollback.assert_not_called()


def test_load_database_reuses_existing_alarm_with_same_field_set():
    # Existing BALVALV alarm 7 has the same fields (in a different order); SOOSCHD alarm 8 has a different field
    existing = [
        (7, 'BALVALV', 'PowerIn_Total'), (7, 'BALVALV', 'PowerIn_SwingTank2'), (7, 'BALVALV', 'PowerIn_SwingTank1'),
        (8, 'SOOSCHD', 'PowerIn_Other'),
    ]
    configMock, cursor_mock, con_mock = _make_config(existing)

    assert AlarmSetLoader().load_database(configMock, _make_df()) is True

    alarm_inserts = _queries(cursor_mock, "INSERT INTO alarms")
    assert [c[0][1][1] for c in alarm_inserts] == ['SOOSCHD']
    field_upserts = _queries(cursor_mock, "INSERT INTO alarm_field")
    assert [c[0][1][0] for c in field_upserts] == [7, 7, 7, 100, 100]
    assert _queries(cursor_mock, "DELETE") == []


def test_load_database_defaults_site_name_from_config():
    configMock, cursor_mock, con_mock = _make_config()
    AlarmSetLoader().load_database(configMock, _make_df())
    configMock.get_site_name.assert_called_once()
    assert cursor_mock.execute.call_args_list[0][0][1] == ('test_site',)


def test_load_database_connection_failure():
    configMock = MagicMock()
    configMock.connect_siteConfig_db.return_value = (None, None)
    assert AlarmSetLoader().load_database(configMock, _make_df()) is False


def test_load_database_rolls_back_on_exception():
    configMock, cursor_mock, con_mock = _make_config()

    def execute_side_effect(sql, *args, **kwargs):
        if sql.startswith("INSERT INTO alarm_field"):
            raise Exception("boom")
    cursor_mock.execute.side_effect = execute_side_effect

    assert AlarmSetLoader().load_database(configMock, _make_df()) is False
    con_mock.rollback.assert_called_once()
    con_mock.commit.assert_not_called()


def test_record_set_alarm_merges_and_dedupes():
    alarm = Alarm(pd.DataFrame(columns=['variable_name', 'alarm_codes', 'pretty_name']), alarm_tag='SOOSCHD')
    alarm.record_set_alarm([['PowerIn_HPWH', 'loadUp', 1.0, None, None]])
    alarm.record_set_alarm([['PowerIn_HPWH', 'shed', 0.0, None, None]])
    alarm.record_set_alarm([['PowerIn_HPWH', 'loadUp', 5.0, None, None]])  # already recorded: ignored
    alarm.record_set_alarm([])

    df = alarm.get_alarm_set_df()
    assert list(df.columns) == Alarm.ALARM_SET_COLUMNS
    assert df[['field_name', 'field_attribute', 'range_param_1']].values.tolist() == [
        ['PowerIn_HPWH', 'loadUp', 1.0], ['PowerIn_HPWH', 'shed', 0.0]]
    assert set(df['field_set']) == {'PowerIn_HPWH'}


def test_record_set_alarm_same_field_twice_in_one_alarm():
    alarm = Alarm(pd.DataFrame(columns=['variable_name', 'alarm_codes', 'pretty_name']), alarm_tag='SOOCHNG')
    alarm.record_set_alarm([['PowerIn_HPWH', 'power', 1.0, None, None],
                            ['Temp_ST', 'on_t', 120.0, None, None],
                            ['Temp_ST', 'off_t', 130.0, None, None]])
    df = alarm.get_alarm_set_df()
    assert len(df) == 3
    assert set(df['field_set']) == {'PowerIn_HPWH;Temp_ST'}


def test_record_set_alarm_rejects_bad_items():
    alarm = Alarm(pd.DataFrame(columns=['variable_name', 'alarm_codes', 'pretty_name']), alarm_tag='BOUNDRY')
    with pytest.raises(ValueError):
        alarm.record_set_alarm([['Temp_ST', 'variable', 1.0]])
    with pytest.raises(ValueError):
        alarm.record_set_alarm([['Temp_ST', None, 1.0, None, None]])


def test_load_database_records_config_ids():
    existing = [(7, 'BALVALV', 'PowerIn_Total'), (7, 'BALVALV', 'PowerIn_SwingTank2'), (7, 'BALVALV', 'PowerIn_SwingTank1')]
    configMock, cursor_mock, con_mock = _make_config(existing)
    loader = AlarmSetLoader()
    loader.load_database(configMock, _make_df())
    assert loader.config_ids == {
        ('BALVALV', 'PowerIn_SwingTank1;PowerIn_SwingTank2;PowerIn_Total'): 7,
        ('SOOSCHD', 'PowerIn_HPWH'): 100,
    }


def test_load_database_failure_leaves_config_ids_empty():
    configMock, cursor_mock, con_mock = _make_config()
    cursor_mock.execute.side_effect = Exception("boom")
    loader = AlarmSetLoader()
    loader.load_database(configMock, _make_df())
    assert loader.config_ids == {}


def test_triggered_alarms_tagged_with_field_set():
    alarm = Alarm(pd.DataFrame(columns=['variable_name', 'alarm_codes', 'pretty_name']), alarm_tag='HPINLET')
    t0 = pd.Timestamp('2026-01-01 00:00')
    alarm.record_set_alarm([['PowerIn_HPWH1', 'power', 1.0, None, None], ['Temp_HPWH1_Inlet', 'in_t', 115.0, None, None]])
    alarm._add_an_alarm(t0, t0 + pd.Timedelta(minutes=5), 'Temp_HPWH1_Inlet', 'detail')
    alarm.record_set_alarm([['PowerIn_HPWH2', 'power', 1.0, None, None], ['Temp_HPWH2_Inlet', 'in_t', 115.0, None, None]])
    alarm._add_an_alarm(t0, t0 + pd.Timedelta(minutes=5), 'Temp_HPWH2_Inlet', 'detail')
    # explicit field_set overrides the most recently recorded alarm
    alarm._add_an_alarm(t0, t0 + pd.Timedelta(minutes=5), 'Temp_HPWH1_Inlet', 'detail', field_set='PowerIn_HPWH1;Temp_HPWH1_Inlet')

    df = alarm._convert_silent_alarm_dict_to_df(alarm.triggered_alarms)
    assert sorted(zip(df['variable_name'], df['field_set'])) == [
        ('Temp_HPWH1_Inlet', 'PowerIn_HPWH1;Temp_HPWH1_Inlet'),
        ('Temp_HPWH2_Inlet', 'PowerIn_HPWH2;Temp_HPWH2_Inlet'),
    ]


def test_add_config_ids_maps_and_drops_field_set():
    from ecopipeline.event_tracking.event_tracking import _add_config_ids
    alarm_df = pd.DataFrame({'alarm_type': ['HPINLET', 'BOUNDRY'], 'variable_name': ['T1', 'T2'],
                             'field_set': ['P1;T1', 'T2']})
    out = _add_config_ids(alarm_df, {('HPINLET', 'P1;T1'): 12})
    assert 'field_set' not in out.columns
    assert str(out['config_id'].dtype) == 'Int64'
    assert out['config_id'].iloc[0] == 12 and pd.isna(out['config_id'].iloc[1])


def _alarm_loader_run(existing_alarm_rows, alarm_df):
    from ecopipeline.load.AlarmLoader import AlarmLoader
    configMock, cursor_mock, con_mock = _make_config()
    configMock.connect_db.return_value = (con_mock, cursor_mock)
    # 1st fetchall: existing alarms lookup; later fetchalls: overlapping instances (none)
    cursor_mock.fetchall.side_effect = [existing_alarm_rows] + [[]] * 10
    cursor_mock.fetchone.return_value = (55,)
    loader = AlarmLoader()
    loader.check_table_exists = MagicMock(return_value=True)
    assert loader.load_database(configMock, alarm_df, 'alarm', 'db') is True
    return cursor_mock


def test_alarm_loader_inserts_config_id():
    t0 = pd.Timestamp('2026-01-01')
    alarm_df = pd.DataFrame({'start_time_pt': [t0], 'end_time_pt': [t0 + pd.Timedelta(hours=1)],
                             'alarm_type': ['HPINLET'], 'variable_name': ['T1'], 'certainty': [3], 'config_id': [12]})
    cursor_mock = _alarm_loader_run([], alarm_df)
    insert = [c for c in cursor_mock.execute.call_args_list if 'INSERT INTO alarm (' in c[0][0]][0]
    assert 'config_id' in insert[0][0]
    assert insert[0][1][-1] == 12 and type(insert[0][1][-1]) is int


def test_alarm_loader_fills_null_config_id_on_existing_alarm():
    t0 = pd.Timestamp('2026-01-01')
    alarm_df = pd.DataFrame({'start_time_pt': [t0], 'end_time_pt': [t0 + pd.Timedelta(hours=1)],
                             'alarm_type': ['HPINLET'], 'variable_name': ['T1'], 'certainty': [3], 'config_id': [12]})
    existing = [(9, 'HPINLET', 'T1', t0 - pd.Timedelta(days=1), t0 + pd.Timedelta(days=1))]
    cursor_mock = _alarm_loader_run(existing, alarm_df)
    fills = [c for c in cursor_mock.execute.call_args_list if 'config_id IS NULL' in c[0][0]]
    assert len(fills) == 1 and fills[0][0][1] == (12, 9)
    assert not [c for c in cursor_mock.execute.call_args_list if 'INSERT INTO alarm (' in c[0][0]]
