import pandas as pd
from datetime import datetime
from ecopipeline import ConfigManager
from ecopipeline.load.Loader import Loader


class AlarmSetLoader(Loader):
    """
    Loader subclass for writing alarm configuration to the SiteConfig
    ``alarms`` and ``alarm_field`` tables.

    An alarm is identified by its site, alarm type and set of field names.
    An alarm already in ``alarms`` keeps its ``alarm_id``, and only its
    ``alarm_field`` rows are inserted or updated. Nothing is deleted: alarms
    and fields absent from the DataFrame stay in the tables.
    """

    def __init__(self):
        super().__init__()
        # (alarm_type, field_set) -> SiteConfig alarms.alarm_id, filled by load_database()
        self.config_ids = {}

    REQUIRED_COLUMNS = ['alarm_type', 'field_set', 'field_name', 'field_attribute',
                        'range_param_1', 'range_param_2', 'range_param_3']

    def load_database(self, config: ConfigManager, alarm_set_df: pd.DataFrame, site_name: str = None) -> bool:
        """
        Upsert a site's alarm configuration into the SiteConfig database.

        For each alarm (rows sharing ``alarm_type`` and ``field_set``), finds
        the site's existing alarm with the same type and field names, or
        inserts a new ``alarms`` row. Each of its fields is then upserted into
        ``alarm_field`` on ``(alarm_id, field_name, field_attribute)``,
        replacing the range parameters. New ``alarms`` rows and every
        upserted ``alarm_field`` row get ``updated_at`` set to the time of the
        upload and ``updated_by`` set to ``"automated"``.

        Parameters
        ----------
        config : ConfigManager
            The ConfigManager object that holds configuration data for the pipeline.
        alarm_set_df : pd.DataFrame
            Alarm configuration from :meth:`Alarm.get_alarm_set_df`, one row per
            alarm field. Required columns: ``alarm_type``, ``field_set``,
            ``field_name``, ``field_attribute``, ``range_param_1``,
            ``range_param_2``, ``range_param_3``.
        site_name : str, optional
            Site name to associate alarms with. Defaults to
            ``config.get_site_name()``.

        After a successful load, :attr:`config_ids` maps each alarm's
        ``(alarm_type, field_set)`` to its ``alarm_id``.

        Returns
        -------
        bool
            ``True`` if all rows were loaded successfully; ``False`` if the
            database could not be reached or an exception occurred
            (transaction is rolled back).

        Raises
        ------
        Exception
            If ``alarm_set_df`` is missing any of the required columns.
        """
        if alarm_set_df.empty:
            print("No alarm sets to load. DataFrame is empty.")
            return True

        missing_columns = [col for col in self.REQUIRED_COLUMNS if col not in alarm_set_df.columns]
        if missing_columns:
            raise Exception(f"alarm_set_df is missing required columns: {missing_columns}")

        if site_name is None:
            site_name = config.get_site_name()

        connection, cursor = config.connect_siteConfig_db(quiet_connection=True)
        if connection is None:
            print("Unable to load alarm sets: could not connect to SiteConfig database.")
            return False

        to_db = ConfigManager._to_db_value
        updated_at = datetime.now()
        try:
            existing_alarm_ids = self._get_existing_alarm_ids(cursor, site_name)

            field_upsert_sql = (
                "INSERT INTO alarm_field (alarm_id, field_name, field_attribute, "
                "range_param_1, range_param_2, range_param_3, updated_at, updated_by) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE range_param_1 = VALUES(range_param_1), "
                "range_param_2 = VALUES(range_param_2), range_param_3 = VALUES(range_param_3), "
                "updated_at = VALUES(updated_at), updated_by = VALUES(updated_by)"
            )

            new_alarm_count = 0
            config_ids = {}
            for (alarm_type, field_set), alarm_rows in alarm_set_df.groupby(['alarm_type', 'field_set'], sort=False):
                alarm_key = (alarm_type, frozenset(alarm_rows['field_name']))
                alarm_id = existing_alarm_ids.get(alarm_key)
                if alarm_id is None:
                    cursor.execute(
                        "INSERT INTO alarms (site_name, alarm_type, updated_at, updated_by) VALUES (%s, %s, %s, %s)",
                        (site_name, alarm_type, updated_at, "automated"))
                    alarm_id = cursor.lastrowid
                    existing_alarm_ids[alarm_key] = alarm_id
                    new_alarm_count += 1
                config_ids[(alarm_type, field_set)] = alarm_id

                for _, row in alarm_rows.iterrows():
                    cursor.execute(field_upsert_sql, (
                        alarm_id, row['field_name'], row['field_attribute'],
                        to_db(row['range_param_1']), to_db(row['range_param_2']),
                        to_db(row['range_param_3']), updated_at, "automated"))

            connection.commit()
            self.config_ids = config_ids
            alarm_count = alarm_set_df.groupby(['alarm_type', 'field_set']).ngroups
            print(f"Successfully loaded {alarm_count} alarms ({new_alarm_count} new) for site {site_name}.")
            return True

        except Exception as e:
            print(f"Error loading alarm sets: {e}")
            connection.rollback()
            return False

        finally:
            cursor.close()
            connection.close()

    @staticmethod
    def _get_existing_alarm_ids(cursor, site_name: str) -> dict:
        """Map ``(alarm_type, frozenset of field names)`` to ``alarm_id`` for the site's alarms."""
        cursor.execute(
            "SELECT a.alarm_id, a.alarm_type, f.field_name FROM alarms a "
            "LEFT JOIN alarm_field f ON a.alarm_id = f.alarm_id "
            "WHERE a.site_name = %s",
            (site_name,))
        fields_by_alarm = {}
        for alarm_id, alarm_type, field_name in cursor.fetchall():
            alarm_type_fields = fields_by_alarm.setdefault(alarm_id, (alarm_type, set()))
            if field_name is not None:
                alarm_type_fields[1].add(field_name)

        existing_alarm_ids = {}
        for alarm_id, (alarm_type, field_names) in sorted(fields_by_alarm.items()):
            # If the table holds duplicates, keep the oldest alarm_id
            existing_alarm_ids.setdefault((alarm_type, frozenset(field_names)), alarm_id)
        return existing_alarm_ids
