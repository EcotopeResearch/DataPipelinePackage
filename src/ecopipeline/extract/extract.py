from typing import List
import pandas as pd
import openmeteo_requests
import re
from ftplib import FTP
from datetime import datetime, timedelta
import gzip
import os
import json
import csv
from ecopipeline.utils.unit_convert import temp_c_to_f, divide_num_by_ten, windspeed_mps_to_knots, precip_cm_to_mm, conditions_index_to_desc
from ecopipeline import ConfigManager
import numpy as np
import sys
from pytz import timezone, utc
import mysql.connector.errors as mysqlerrors
import requests
import subprocess
import traceback
from .file_processors.CSVProcessor import CSVProcessor
from .file_processors.LongCSVProcessor import LongCSVProcessor
from .file_processors.JSONProcessor import JSONProcessor
from .file_processors.ModbusCSVProcessor import ModbusCSVProcessor
from .file_processors.DentCSVProcessor import DentCSVProcessor
from .file_processors.FlowCSVProcessor import FlowCSVProcessor
from .file_processors.MSACSVProcessor import MSACSVProcessor
from .file_processors.EGaugeCSVProcessor import EGaugeCSVProcessor
from .file_processors.SmallPlanetCSVProcessor import SmallPlanetCSVProcessor
from .api_extractors.ThingsBoard import ThingsBoard
from .api_extractors.Skycentrics import Skycentrics
from .api_extractors.FieldManager import FieldManager
from .api_extractors.LiCOR import LiCOR
from .api_extractors.Bluebot import Bluebot
from .api_extractors.PiExtractor import PiExtractor

def _to_naive_local_index(index : pd.Index, time_zone : str = None) -> pd.Index:
    """Return ``index`` as a timezone-naive DatetimeIndex in local time.

    Handles tz-aware indexes, already-naive indexes, and object indexes of
    timestamps with mixed UTC offsets (e.g. data spanning a DST change).
    """
    if not isinstance(index, pd.DatetimeIndex):
        # Mixed offsets leave an object Index; parse as UTC to get one time zone
        index = pd.to_datetime(index, utc=True)
    if index.tz is None:
        return index
    if time_zone is not None:
        index = index.tz_convert(time_zone)
    return index.tz_localize(None)

def central_extract_function(config : ConfigManager, process_type : str, start_time: datetime = None, end_time: datetime = None, use_defaults : bool = True,
                 raw_time_column : str = 'DateTime', time_column_format : str ='%Y/%m/%d %H:%M:%S', filename_date_format : str = "%Y%m%d%H%M%S",
                 file_prefix : str = "", data_sub_dir : str = "", date_string_start_idx : int = -17, date_string_end_idx : int = -3,
                 time_zone : str = "America/Los_Angeles", site : str = "", system : str = "", pull_weather_data : bool = True,
                 prevent_csv_reprocess : bool = False, field_column_name : str = 'field', value_column_name : str = 'value',
                 strip_time_zone_suffix : bool = False) -> [pd.DataFrame, pd.DataFrame]:
    """
    Primary entry point for the extract stage of the data pipeline.

    Dispatches to the appropriate file-based or API-based extractor based on
    ``process_type``, reads raw sensor data into a DataFrame, and then fetches
    matching outdoor air temperature (OAT) weather data from Open Meteo for
    the same time window.  When ``start_time`` is ``None`` the function queries
    the database for the timestamp of the last available minute record and
    extracts only data newer than that point (normal run mode).  When
    ``start_time`` is provided explicitly the function performs a reprocess run,
    reading from already-saved CSV files for API-based process types instead of
    hitting the remote API again.

    Parameters
    ----------
    config : ConfigManager
        Configuration object that stores database credentials, directory paths,
        API tokens, and site metadata used throughout the pipeline.
    process_type : str
        Identifier for the extraction method.  Accepted values are ``"csv"``,
        ``"csv_long"``, ``"csv_mb"``, ``"csv_dent"``, ``"csv_flow"``,
        ``"csv_msa"``, ``"csv_egauge"``, ``"csv_small_planet"``, ``"json"``,
        ``"api_tb"``, ``"api_skycentrics"``, ``"api_fm"``, ``"api_licor"``,
        ``"api_bluebot"``, and ``"api_pi"``.
    start_time : datetime, optional
        Inclusive start of the extraction window in local time.  If ``None``
        the start time is derived from :func:`get_last_full_day_from_db`.
    end_time : datetime, optional
        Exclusive end of the extraction window in local time.  If ``None`` data
        is extracted up to the most recent available record.
    use_defaults : bool, optional
        When ``True`` (default) the function overwrites ``raw_time_column`` and
        ``time_column_format`` with the standard defaults for ``process_type``
        via :func:`_get_time_indicator_defaults`.
    raw_time_column : str, optional
        Name of the timestamp column in raw data files.  Default is
        ``'DateTime'``.  Ignored when ``use_defaults`` is ``True``.
    time_column_format : str, optional
        ``strptime``-compatible format string for parsing ``raw_time_column``.
        Default is ``'%Y/%m/%d %H:%M:%S'``.  Ignored when ``use_defaults`` is
        ``True``.
    filename_date_format : str, optional
        ``strftime``-compatible format string used to parse dates embedded in
        raw data filenames.  Default is ``"%Y%m%d%H%M%S"``.
    file_prefix : str, optional
        Optional prefix used to filter which files in the data directory are
        ingested.  Default is ``""``.
    data_sub_dir : str, optional
        Sub-directory path appended to the configured data directory when
        locating raw data files (e.g. ``"DENT/"``).  Default is ``""``.
    date_string_start_idx : int, optional
        Character index marking the start of the date substring within each
        filename.  Default is ``-17``.
    date_string_end_idx : int, optional
        Character index marking the end of the date substring within each
        filename.  Default is ``-3``.
    time_zone : str, optional
        IANA time-zone name used to localise timestamps in the returned
        DataFrames (e.g. ``"America/Los_Angeles"``).  Default is
        ``"America/Los_Angeles"``.
    site : str, optional
        Site identifier passed to ``SmallPlanetCSVProcessor`` to filter data
        to a single site when a file contains data for multiple sites.
        Default is ``""``.
    system : str, optional
        System identifier passed to ``SmallPlanetCSVProcessor`` to filter data
        to a single system.  Default is ``""``.
    pull_weather_data : bool, optional
        Default True. Set to False to avoid pulling weather data from Open Meteo
    prevent_csv_reprocess : bool
        Default False. Set true to force API pull rather than using CSV files from previous pulls if reprocessing data
    field_column_name : str, optional
        Name of the column holding the sensor/field name for each row in a
        long-form CSV.  Each distinct value becomes a column in the returned
        DataFrame.  Only used by ``"csv_long"``.  Default is ``'field'``.
    value_column_name : str, optional
        Name of the column holding the measurement for each row in a long-form
        CSV.  Only used by ``"csv_long"``.  Default is ``'value'``.
    strip_time_zone_suffix : bool, optional
        When ``True``, remove the final whitespace-delimited token from each
        timestamp string before parsing (e.g. the ``'PDT'`` in
        ``'22-Aug-26 12:00 AM PDT'``), so ``time_column_format`` does not need
        a ``%Z`` directive.  Requires ``use_defaults=False`` together with an
        explicit ``time_column_format``.  Only used by ``"csv"`` and ``"csv_long"``.
        Default is ``False``.

    Returns
    -------
    pd.DataFrame
        Raw sensor data indexed by timestamp.  Empty if no data was found for
        the requested time window.
    pd.DataFrame
        Hourly outdoor air temperature data from Open Meteo indexed by
        timestamp, covering the same time window as the raw data.  Empty if
        the raw DataFrame is empty or if the weather request fails.

    Raises
    ------
    Exception
        If ``process_type`` is not one of the recognised extraction method
        strings.
    """
    print("++++++++++++ EXTRACT ++++++++++++")
    reprocess = True
    if start_time is None:
        start_time = get_last_full_day_from_db(config, tz_aware = False)
        print(f"last full day in database found to be {start_time.strftime('%Y/%m/%d %H:%M:%S')}")
        reprocess = False
    if end_time is None:
        print(f"Attempting to extract data from {start_time.strftime('%Y/%m/%d %H:%M:%S')} to present.")
    else:
        print(f"Attempting to extract data from {start_time.strftime('%Y/%m/%d %H:%M:%S')} to {end_time.strftime('%Y/%m/%d %H:%M:%S')}.")

    raw_df = pd.DataFrame()
    weather_df = pd.DataFrame()
    raw_time_column, time_column_format = _get_time_indicator_defaults(process_type, raw_time_column, time_column_format, use_defaults)

    if process_type == "json" or "csv" in process_type:
        if process_type == "csv":
            file_processor = CSVProcessor(config, start_time, end_time, raw_time_column, time_column_format, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, strip_time_zone_suffix=strip_time_zone_suffix)
        elif process_type == "csv_long":
            file_processor = LongCSVProcessor(config, start_time, end_time, raw_time_column, time_column_format, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, field_column_name=field_column_name, value_column_name=value_column_name,
                    strip_time_zone_suffix=strip_time_zone_suffix)
        elif process_type == "csv_mb":
            file_processor = ModbusCSVProcessor(config, start_time, end_time, raw_time_column, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx)
        elif process_type == "csv_dent":
            file_processor = DentCSVProcessor(config, start_time, end_time, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx)
        elif process_type == "csv_flow":
            file_processor = FlowCSVProcessor(config, start_time, end_time, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx)
        elif process_type == "csv_msa":
            file_processor = MSACSVProcessor(config, start_time, end_time, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, time_zone=time_zone)
        elif process_type == "csv_egauge":
            file_processor = EGaugeCSVProcessor(config, start_time, end_time, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, time_zone=time_zone)
        elif process_type == "csv_small_planet":
            file_processor = SmallPlanetCSVProcessor(config, start_time, end_time, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, site=site, system=system, time_zone=time_zone)
        elif process_type == "json":
            file_processor = JSONProcessor(config, start_time, end_time, raw_time_column, time_column_format, filename_date_format, file_prefix, data_sub_dir,
                    date_string_start_idx, date_string_end_idx, True, time_zone)
        else:
            raise Exception(f"{process_type} is not a recognized extraction method.")
        raw_df = file_processor.get_raw_data()
    elif "api_" in process_type:
        merge_process = False
        if reprocess and not prevent_csv_reprocess:
            last_db_day = get_last_full_day_from_db(config, tz_aware = False)
            if end_time is None or end_time > last_db_day:
                print("Time frame includes existing data and new data.")
                merge_process = True
            file_processor = CSVProcessor(config, start_time, end_time, raw_time_column, time_column_format, filename_date_format, file_prefix, data_sub_dir,
                 -18, -4, time_zone=time_zone)
            raw_df = file_processor.get_raw_data()
            if merge_process and start_time < last_db_day:
                start_time = last_db_day
        if prevent_csv_reprocess or not reprocess or merge_process:
            if process_type == "api_tb":
                api_extractor = ThingsBoard(config, start_time, end_time, sub_directory=data_sub_dir)
            elif process_type == "api_tb_specified":
                api_extractor = ThingsBoard(config, start_time, end_time, sub_directory=data_sub_dir, specified_keys=True)
            elif process_type == "api_skycentrics":
                if time_zone is None or time_zone == 'America/Los_Angeles':
                    time_zone = 'US/Pacific'
                api_extractor = Skycentrics(config, start_time, end_time, time_zone=time_zone, sub_directory=data_sub_dir)
            elif process_type == "api_fm":
                api_extractor = FieldManager(config, start_time, end_time, sub_directory=data_sub_dir)
            elif process_type == "api_licor":
                api_extractor = LiCOR(config, start_time, end_time, sub_directory=data_sub_dir)
            elif process_type == "api_bluebot":
                api_extractor = Bluebot(config, start_time, end_time, sub_directory=data_sub_dir)
            elif process_type == "api_pi":
                api_extractor = PiExtractor(config, start_time, end_time, sub_directory=data_sub_dir)
            else:
                raise Exception(f"{process_type} is not a recognized extraction method.")
            if merge_process:
                print("Merging existing data and new data...")
                api_df = api_extractor.get_raw_data()
                if not (raw_df.empty or api_df.empty):
                    raw_df.index = _to_naive_local_index(raw_df.index, time_zone)
                    api_df.index = _to_naive_local_index(api_df.index, time_zone)
                raw_df = pd.concat([raw_df, api_df])
            else:
                raw_df = api_extractor.get_raw_data()

    if not raw_df.empty and pull_weather_data:
        print(f"Successfully pulled raw data. Index range: {raw_df.index.min().strftime('%Y/%m/%d %H:%M:%S')} to {raw_df.index.max().strftime('%Y/%m/%d %H:%M:%S')}")
        print("Now extracting weather....")
        lat, long = _get_lat_and_long(config)
        weather_df = get_OAT_open_meteo(lat, long, raw_df.index.min(), raw_df.index.max(), time_zone)
        if not weather_df.empty:
            print(f"Successfully pulled weather data. Index range: {weather_df.index.min().strftime('%Y/%m/%d %H:%M:%S')} to {weather_df.index.max().strftime('%Y/%m/%d %H:%M:%S')}")
        else:
            print("No weather data collected.")
    elif raw_df.empty:
        print("No raw data available for time period.")
    else:
        print("returning raw data. Did not attempt to pull weather data.")
    return raw_df, weather_df

def _get_time_indicator_defaults(process_type : str, raw_time_column : str, time_column_format : str, use_defaults : bool = True) -> list[str]:
    """
    Return the default time-column name and format string for a given process type.

    When ``use_defaults`` is ``False`` the supplied ``raw_time_column`` and
    ``time_column_format`` values are returned unchanged.  Otherwise the
    function looks up the canonical defaults for ``process_type`` from an
    internal mapping and raises an ``Exception`` if the type is unrecognised.

    Parameters
    ----------
    process_type : str
        Extraction method identifier (e.g. ``"csv"``, ``"api_tb"``).
    raw_time_column : str
        Caller-supplied time-column name; returned as-is when
        ``use_defaults`` is ``False``.
    time_column_format : str
        Caller-supplied format string; returned as-is when
        ``use_defaults`` is ``False``.
    use_defaults : bool, optional
        If ``True`` (default) override the supplied values with the
        canonical defaults for ``process_type``.

    Returns
    -------
    list of str
        Two-element list ``[time_column_name, time_column_format]``.

    Raises
    ------
    Exception
        If ``use_defaults`` is ``True`` and ``process_type`` is not
        recognised.
    """
    if not use_defaults:
        return [raw_time_column, time_column_format]
    default_map = {
        "csv" : ['DateTime', '%Y/%m/%d %H:%M:%S'],
        "csv_long" : ['DateTime', '%Y/%m/%d %H:%M:%S'],
        "csv_mb" : ["time(UTC)", '%Y/%m/%d %H:%M:%S'],
        # The following types handle time indexing internally in _read_file_into_df;
        # raw_time_column / time_column_format are unused placeholders.
        "csv_dent" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "csv_flow" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "csv_msa" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "csv_egauge" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "csv_small_planet" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "json" : ['time', '%Y/%m/%d %H:%M:%S'],
        "api_tb" : ['time_pt', '%Y-%m-%d %H:%M:%S.%f'],
        "api_tb_specified" : ['time_pt', '%Y-%m-%d %H:%M:%S.%f'],
        "api_skycentrics" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "api_fm" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "api_licor" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "api_bluebot" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
        "api_pi" : ['time_pt', '%Y-%m-%d %H:%M:%S'],
    }
    if process_type in default_map:
        return default_map[process_type]
    else:
        raise Exception(f"{process_type} is not a recognized method of extraction. Must be one of [{', '.join(default_map.keys())}]")
    

def get_last_full_day_from_db(config : ConfigManager, table_identifier : str = "minute", tz_aware : bool = True) -> datetime:
    """
    Retrieve the timestamp of the last fully recorded minute from the database.

    Queries the table identified by ``table_identifier`` in the pipeline
    database and returns the most recent timestamp.  If the most recent row
    does not fall exactly at 23:59, the function assumes the day is incomplete
    and rolls back to the previous day at 23:59:00.  If the table is empty or
    the query fails, a default datetime of 2000-01-09 23:59:00 US/Pacific is
    returned.

    Parameters
    ----------
    config : ConfigManager
        Configuration object that provides database connection details and
        table metadata for the pipeline.
    table_identifier : str, optional
        Key used to look up the target table name in the pipeline config.
        Default is ``"minute"``.
    tz_aware : bool
        determines if returned default date is timezone aware

    Returns
    -------
    datetime
        End of the last fully populated day found in the database, or a
        default past datetime if no data is available.
    """
    # config_dict = get_login_info(["minute"], config)
    table_config_dict = config.get_db_table_info([table_identifier])
    # db_connection, db_cursor = connect_db(config_info=config_dict['database'])
    db_connection, db_cursor = config.connect_db()
    return_time = datetime(year=2000, month=1, day=9, hour=23, minute=59, second=0) # arbitrary default time
    if tz_aware:
        return_time = return_time.astimezone(timezone('US/Pacific')) # arbitrary default time
    
    try:
        db_cursor.execute(
            f"select * from {table_config_dict[table_identifier]['table_name']} order by time_pt DESC LIMIT 1")

        last_row_data = pd.DataFrame(db_cursor.fetchall())
        if len(last_row_data.index) > 0:
            last_time = last_row_data[0][0] # get time from last_data_row[0][0] TODO probably better way to do this
            
            if ((last_time.hour != 23) or (last_time.minute != 59)):
                return_time = last_time - timedelta(days=1)
                return_time = return_time.replace(hour=23, minute=59, second=0)
            else:
                return_time = last_time 
        else:
            print("Database has no previous data. Using default time to extract data.")
    except mysqlerrors.Error:
        print("Unable to find last timestamp in database. Using default time to extract data.")

    db_cursor.close()
    db_connection.close()
    
    return return_time

def get_db_row_from_time(time: datetime, config : ConfigManager) -> pd.DataFrame:
    """
    Extracts a row from the applicable minute table in the database for the given datetime or returns empty dataframe if none exists

    Parameters
    ---------- 
    time : datetime
        The time index to get the row from
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline 
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing the row or empty if no row exists for the timestamp
    """
    # config_dict = get_login_info(["minute"], config_file_path)
    # db_connection, db_cursor = connect_db(config_info=config_dict['database'])
    table_config_dict = config.get_db_table_info(["minute"])
    db_connection, db_cursor = config.connect_db()
    row_data = pd.DataFrame()

    try:
        db_cursor.execute(
            f"SELECT * FROM {table_config_dict['minute']['table_name']} WHERE time_pt = '{time}'")
        row = db_cursor.fetchone()
        if row is not None:
            col_names = [desc[0] for desc in db_cursor.description]
            row_data = pd.DataFrame([row], columns=col_names)
    except mysqlerrors.Error as e:
        print("Error executing sql query.")
        print("MySQL error: {}".format(e))

    db_cursor.close()
    db_connection.close()

    return row_data

def extract_new(startTime: datetime, filenames: List[str], decihex = False, timeZone: str = None, endTime: datetime = None, dateStringStartIdx : int = -17,
                dateStringEndIdx : int = -3, dateFormat : str = "%Y%m%d%H%M%S", epochFormat : bool = False) -> List[str]:
    """
    Function filters the filenames to only those equal to or newer than the date specified startTime.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    If filenames are in deciheximal, The function can still handel it. Note that for some projects,
    files are dropped at irregular intervals so data cannot be filtered by exact date.

    Currently, this function expects file names to be in one of three formats:

    1. default (set decihex = False) format assumes file names are in format such that characters [-17,-3] in the file names string
        are the files date in the form "%Y%m%d%H%M%S" 
    2. deciheximal (set decihex = True) format assumes file names are in format such there is a deciheximal value between a '.' and '_' character in each filename string
        that has a deciheximal value equal to the number of seconds since January 1, 1970 to represent the timestamp of the data in the file.
    3. custom format is the same as default format but uses a custom date format with the dateFormat parameter and expects the date to be characters [dateStringStartIdx,dateStringEndIdx]

    Parameters
    ----------  
    startTime: datetime
        The point in time for which we want to start the data extraction from. This 
        is local time from the data's index. 
    filenames: List[str]
        List of filenames to be filtered by those equal to or newer than startTime
    decihex: bool
        Defaults to False. Set to True if filenames contain date of data in deciheximal format
    timeZone: str
        The timezone for the indexes in the output dataframe as a string. Must be a string recognized as a 
        time stamp by the pandas tz_localize() function https://pandas.pydata.org/docs/reference/api/pandas.Series.tz_localize.html
        defaults to None
    dateStringStartIdx: int
        The character index in each file where the date in format starts. Default is -17 (meaning 17 characters from the end of the filename string)
    dateStringEndIdx: int
        The character index in each file where the date in format ends. Default is -3 (meaning 3 characters from the end of the filename string)
    
    Returns
    -------
    List[str]: 
        Filtered list of filenames
    """
    print("WARNING: extract_new() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")

    if decihex:
        base_date = datetime(1970, 1, 1)
        file_dates = [pd.Timestamp(base_date + timedelta(seconds = int(re.search(r'\.(.*?)_', filename.split("/")[-1]).group(1), 16))) for filename in filenames] #convert decihex to dates, these are in utc
        if timeZone == None:
            file_dates_local = [file_date.tz_localize('UTC').tz_localize(None) for file_date in file_dates] #convert utc 
        else:
            file_dates_local = [file_date.tz_localize('UTC').tz_convert(timezone(timeZone)).tz_localize(None) for file_date in file_dates] #convert utc to local zone with no awareness

        return_list = [filename for filename, local_time in zip(filenames, file_dates_local) if local_time > startTime and (endTime is None or local_time < endTime)]


    else: 
        endTime_int = endTime
        if epochFormat:
            startTime_int = int(startTime.timestamp())
            if not endTime is None:
                endTime_int = int(endTime.timestamp())
        else:
            startTime_int = int(startTime.strftime(dateFormat))
            if not endTime is None:
                endTime_int = int(endTime.strftime(dateFormat)
                                  )
        return_list = list(filter(lambda filename: int(filename[dateStringStartIdx:dateStringEndIdx]) >= startTime_int and (endTime_int is None or int(filename[dateStringStartIdx:dateStringEndIdx]) < endTime_int), filenames))
    return return_list

def extract_files(extension: str, config: ConfigManager, data_sub_dir : str = "", file_prefix : str = "") -> List[str]:
    """
    Function takes in a file extension and subdirectory and returns a list of paths files in the directory of that type.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    extension : str
        File extension of raw data files as string (e.g. ".csv", ".gz", ...)
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline 
    data_sub_dir : str
        defaults to an empty string. If the files being accessed are in a sub directory of the configured data directory, use this parameter to point there.
        e.g. if the data files you want to extract are in "path/to/data/DENT/" and your configured data directory is "path/to/data/", put "DENT/" as the data_sub_dir
    file_prefix : str
        File name prefix of raw data file if only file names with a certain prefix should be processed.
    
    Returns
    ------- 
    List[str]: 
        List of filenames
    """
    print("WARNING: extract_files() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    os.chdir(os.getcwd())
    filenames = []
    full_data_path = f"{config.data_directory}{data_sub_dir}"
    for file in os.listdir(full_data_path):
        if file.endswith(extension) and file.startswith(file_prefix):
            full_filename = os.path.join(full_data_path, file)
            filenames.append(full_filename)

    return filenames


def json_to_df(json_filenames: List[str], time_zone: str = 'US/Pacific') -> pd.DataFrame:
    """
    Function takes a list of gz/json filenames and reads all files into a singular dataframe.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    json_filenames: List[str]
        List of filenames to be processed into a single dataframe 
    time_zone: str
        The timezone for the indexes in the output dataframe as a string. Must be a string recognized as a 
        time stamp by the pandas tz_localize() function https://pandas.pydata.org/docs/reference/api/pandas.Series.tz_localize.html
        defaults to 'US/Pacific'
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from all files with column headers the same as the variable names in the files
    """
    print("WARNING: json_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    temp_dfs = []
    for file in json_filenames:
        try:
            data = gzip.open(file)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        try:
            data = json.load(data)
        except json.decoder.JSONDecodeError:
            print('Empty or invalid JSON File')
            return
        try:
            norm_data = pd.json_normalize(data, record_path=['sensors'], meta=['device', 'connection', 'time'])
            if len(norm_data) != 0:

                norm_data["time"] = pd.to_datetime(norm_data["time"])

                norm_data["time"] = norm_data["time"].dt.tz_localize("UTC").dt.tz_convert(time_zone)
                norm_data = pd.pivot_table(norm_data, index="time", columns="id", values="data")
                # Round :59:59 timestamps up to the next minute (work around for
                # json format from sensors). The index is rebuilt rather than
                # mutated through .values, which is read-only in pandas 3.
                idx = norm_data.index
                needs_bump = (idx.minute == 59) & (idx.second == 59)
                if needs_bump.any():
                    norm_data.index = idx.where(~needs_bump, idx + pd.Timedelta(seconds=1))
                temp_dfs.append(norm_data)
        except Exception:
            print(f'Could not process {file}. Empty or improperly formated.')

    df = pd.concat(temp_dfs, ignore_index=False)
    return df  

def csv_to_df(csv_filenames: List[str], mb_prefix : bool = False, round_time_index : bool = True, create_time_pt_idx : bool = False, original_time_columns : str = 'DateTime', time_format : str ='%Y/%m/%d %H:%M:%S') -> pd.DataFrame:
    """
    Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for aquisuite data.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    csv_filenames: List[str]
        List of filenames to be processed into a single dataframe 
    mb_prefix: bool
        A boolean that signifys if the data is in modbus form- if set to true, will prepend modbus prefix to each raw varriable name
    round_time_index: bool
        A boolean that signifys if the dataframe timestamp indexes should be rounded down to the nearest minute.
        Should be set to False if there is no column in the data frame called 'time(UTC)' to index on.
        Defaults to True.
    create_time_pt_idx: bool
        set to true if there is a time column in the csv that you wish to convert to a 'time_pt' index. False otherwise
        defaults to false.
    original_time_columns : str
        The name of the time column in the raw datafiles. defaults to 'DateTime'. Only used if create_time_pt_idx is True
        
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from all files with column headers the same as the variable names in the files 
        (with prepended modbus prefix if mb_prefix = True)
    """
    print("WARNING: csv_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    temp_dfs = []
    for file in csv_filenames:
        try:
            data = pd.read_csv(file)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            #raise e  # Raise the caught exception again
            continue
        
        if len(data) != 0:
            if mb_prefix:
                if "time(UTC)" in data.columns:
                    #prepend modbus prefix
                    prefix = file.split("/")[-1].split('.')[0]
                    data["time(UTC)"] = pd.to_datetime(data["time(UTC)"])
                    data = data.set_index("time(UTC)")
                    data = data.rename(columns={col: f"{prefix}_{col}".replace(" ","_") for col in data.columns})
                else:
                    print(f"Error reading {file}: No 'time(UTC)' column found.")
                    continue
                
            temp_dfs.append(data)
    if len(temp_dfs) <= 0:
        print("no data for timefarme.")
        return pd.DataFrame()
    df = pd.concat(temp_dfs, ignore_index=False)

    if create_time_pt_idx:
        df['time_pt'] = pd.to_datetime(df[original_time_columns], format=time_format)
        df.set_index('time_pt', inplace=True)

    if round_time_index:
        #round down all seconds, 99% of points come in between 0 and 30 seconds but there are a few that are higher
        df.index = df.index.floor('min')
        
        #group and sort index
        df = df.groupby(df.index).mean(numeric_only=True)
        df.sort_index(inplace = True)

    return df

def remove_char_sequence_from_csv_header(csv_filenames: List[str], header_sequences_to_remove : List[str] = []):
    """
    Function to remove special characters that can't be processed by pandas pd.read_csv function from csv headers 

    Parameters
    ----------  
    csv_filenames: List[str]
        List of filenames to be processed into a single dataframe 
    header_sequences_to_remove: List[str]
        List of special character sequences to remove from column headers
    """
    for file_path in csv_filenames:
        try:
            with open(file_path, 'r', encoding='ISO-8859-1') as file:
                lines = file.readlines()

            # Process the header line
            header = lines[0]
            replaced = False
            for sequence in header_sequences_to_remove:
                if sequence in header:
                    replaced = True
                    header = header.replace(sequence, "")

            if replaced:
                with open(file_path, 'w', encoding='utf-8') as file:
                    file.write(header)
                    file.writelines(lines[1:])
        except Exception as e:
            print(f"Could not remove special characters from file {file}: {e}")
            #raise e  # Raise the caught exception again
            continue

def dent_csv_to_df(csv_filenames: List[str], round_time_index : bool = True) -> pd.DataFrame:
    """
    Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for aquisuite data.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    csv_filenames: List[str]
        List of filenames to be processed into a single dataframe
    round_time_index: bool
        A boolean that signifys if the dataframe timestamp indexes should be rounded down to the nearest minute.
        Should be set to False if there is no column in the data frame called 'time(UTC)' to index on.
        Defaults to True.

    Returns
    -------
    pd.DataFrame:
        Pandas Dataframe containing data from all files with column headers the same as the variable names in the files
        (with prepended modbus prefix if mb_prefix = True)
    """
    print("WARNING: dent_csv_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    temp_dfs = []
    for file in csv_filenames:
        try:
            # data headers are on row 13
            data = pd.read_csv(file, skiprows=12)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            #raise e  # Raise the caught exception again
            continue

        if len(data) != 0:
            if len(data.columns) >= 3:
                # in dent file format, the first column can be removed and the second and third columns are date and time respectively
                data.columns = ['temp', 'date', 'time'] + data.columns.tolist()[3:]
                data = data.drop(columns=['temp'])
                data['time_pt'] = pd.to_datetime(data['date'] + ' ' + data['time'])
                data = data.set_index("time_pt")
            else:
                print(f"Error reading {file}: No time columns found.")
                continue
                
            temp_dfs.append(data)
    df = pd.concat(temp_dfs, ignore_index=False)
    
    if round_time_index:
        #round down all seconds, 99% of points come in between 0 and 30 seconds but there are a few that are higher
        df.index = df.index.floor('min')
        
        #group and sort index
        df = df.groupby(df.index).mean(numeric_only=True)
        df.sort_index(inplace = True)

    return df

def flow_csv_to_df(csv_filenames: List[str], round_time_index : bool = True) -> pd.DataFrame:
    """
    Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for aquisuite data.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    csv_filenames: List[str]
        List of filenames to be processed into a single dataframe
    round_time_index: bool
        A boolean that signifys if the dataframe timestamp indexes should be rounded down to the nearest minute.
        Should be set to False if there is no column in the data frame called 'time(UTC)' to index on.
        Defaults to True.

    Returns
    -------
    pd.DataFrame:
        Pandas Dataframe containing data from all files with column headers the same as the variable names in the files
        (with prepended modbus prefix if mb_prefix = True)
    """
    print("WARNING: flow_csv_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    temp_dfs = []
    for file in csv_filenames:
        try:
            # data headers are on row 6
            data = pd.read_csv(file, skiprows=6)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            #raise e  # Raise the caught exception again
            continue

        if len(data) != 0:
            if all(x in data.columns.to_list() for x in ['Month','Day','Year','Hour','Minute','Second']):
                # Convert the datetime string to datetime
                date_str = data['Year'].astype(str) + '-' + data['Month'].astype(str).str.zfill(2) + '-' + data['Day'].astype(str).str.zfill(2) + ' ' + data['Hour'].astype(str).str.zfill(2) + ':' + data['Minute'].astype(str).str.zfill(2) + ':' + data['Second'].astype(str).str.zfill(2)
                data['time_pt'] = pd.to_datetime(date_str, format='%Y-%m-%d %H:%M:%S')
                data = data.set_index("time_pt")
            else:
                print(f"Error reading {file}: No time columns found.")
                continue
                
            temp_dfs.append(data)
    df = pd.concat(temp_dfs, ignore_index=False)
    
    if round_time_index:
        #round down all seconds, 99% of points come in between 0 and 30 seconds but there are a few that are higher
        df.index = df.index.floor('min')
        
        #group and sort index
        df = df.groupby(df.index).mean(numeric_only=True)
        df.sort_index(inplace = True)

    return df

def msa_to_df(csv_filenames: List[str], mb_prefix : bool = False, time_zone: str = 'US/Pacific') -> pd.DataFrame:
     """
     Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for MSA data.

     .. deprecated::
         Use :func:`central_extract_function` instead.

     Parameters
     ----------
     csv_filenames : List[str]
         List of filenames
     mb_prefix : bool
         signifys in modbus form- if set to true, will append modbus prefix to each raw varriable
     timezone : str
         local timezone, default is pacific

     Returns
     -------
     pd.DataFrame:
         Pandas Dataframe containing data from all files
     """
     print("WARNING: msa_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
     temp_dfs = []
     for file in csv_filenames:
        try:
            data = pd.read_csv(file)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            continue
        
        if len(data) != 0:
            if mb_prefix:
                #prepend modbus prefix
                prefix = file.split('.')[0].split("/")[-1]

                data['time_pt'] = pd.to_datetime(pd.to_numeric(data['DateEpoch(secs)']), unit='s',  utc=True)
                data['time_pt'] = data['time_pt'].dt.tz_convert('US/Pacific').dt.tz_localize(None)
                data.set_index('time_pt', inplace = True)
                data.drop(columns = 'DateEpoch(secs)', inplace = True)
                data = data.rename(columns={col: f"{prefix}{col}".replace(" ","_").replace("*", "_") for col in data.columns})
                
            temp_dfs.append(data)

     df = pd.concat(temp_dfs, ignore_index=False)
     
     #note sure if we should be rounding down but best I can do atm
     df.index = df.index.floor('min')

     #group and sort index
     df = df.groupby(df.index).mean()
     
     df.sort_index(inplace = True)

     return df

def small_planet_control_to_df(config: ConfigManager, csv_filenames: List[str], site: str = "", system: str = "") -> pd.DataFrame:
    """
    Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for small planet control data.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    This data will have variable names equal variable_name column is Variable_Names.csv so you will not need to use the rename_sensors function
    afterwards.

    Parameters
    ----------
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline. Among other things, this object will point to a file 
        called Varriable_Names.csv in the input folder of the pipeline (e.g. "full/path/to/pipeline/input/Variable_Names.csv")
        The csv this points to should have at least 2 columns called "variable_alias" (the raw name to be changed from) and "variable_name"
        (the name to be changed to). All columns without a cooresponding variable_name will be dropped from the dataframe.
    csv_filenames : List[str]
        List of filenames 
    site: str
        If the pipeline is processing data for a particular site with a dataframe that contains data from multiple sites that 
        need to be prossessed seperatly, fill in this optional varriable to drop data from all other sites in the returned dataframe. 
        Appropriate varriables in your Variable_Names.csv must have a matching substring to this varriable in a column called "site".
    system: str
        If the pipeline is processing data for a particular system with a dataframe that contains data from multiple systems that 
        need to be prossessed seperatly, fill in this optional varriable to drop data from all other systems in the returned dataframe. 
        Appropriate varriables in your Variable_Names.csv must have a matching string to this varriable in a column called "system"
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from all files
    """
    print("WARNING: small_planet_control_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    variable_data = config.get_var_names_df()

    if (site != ""):
        variable_data = variable_data.loc[variable_data['site'] == site]
    if (system != ""):
        variable_data = variable_data.loc[variable_data['system'].str.contains(system, na=False)]

    variable_data = variable_data.loc[:, ['variable_alias', 'variable_name']]
    variable_data.dropna(axis=0, inplace=True)
    variable_alias = list(variable_data["variable_alias"])
    variable_true = list(variable_data["variable_name"])
    variable_alias_true_dict = dict(zip(variable_alias, variable_true))

    temp_dfs = []
    for file in csv_filenames:
        # each file contains a single variable in this format
        try:
            data = pd.read_csv(file)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            continue
        
        if len(data) != 0:
            #prepend modbus prefix MOD_RTU_Nesbit_BTU_17_.Building_DHW_Energy_Total.1713078000
            prefix = file.split('.')[0].split("/")[-1]

            data['time_pt'] = pd.to_datetime(pd.to_numeric(data['DateEpoch(secs)']), unit='s',  utc=True)
            data['time_pt'] = data['time_pt'].dt.tz_convert('US/Pacific').dt.tz_localize(None)
            data.set_index('time_pt', inplace = True)
            data.drop(columns = 'DateEpoch(secs)', inplace = True)
            data = data.rename(columns={col: f"{prefix}{col}".replace(" ","_").replace("*", "_") for col in data.columns})
            data.rename(columns=variable_alias_true_dict, inplace=True)
            # Because there was a name change of varriables in the middle of the data, we rename our sensors here before joining them
            # =======================================================================================================================
            # drop columns that do not have a corresponding true name
            data.drop(columns=[col for col in data if col in variable_alias], inplace=True)
            # drop columns that are not documented in variable names csv file at all
            data.drop(columns=[col for col in data if col not in variable_true], inplace=True)
            #drop null columns
            data = data.dropna(how='all')
            # =======================================================================================================================
            temp_dfs.append(data)

    df = pd.concat(temp_dfs, ignore_index=False)
    
    #note sure if we should be rounding down but best I can do atm
    df.index = df.index.floor('min')

    #group and sort index
    df = df.groupby(df.index).mean()
    
    df.sort_index(inplace = True)

    return df

def egauge_csv_to_df(csv_filenames: List[str]) -> pd.DataFrame:
    """
    Function takes a list of csv filenames and reads all files into a singular dataframe. Use this for small planet control data.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    This data will have variable names equal variable_name column is Variable_Names.csv so you will not need to use the rename_sensors function
    afterwards.

    Parameters
    ----------
    csv_filenames : List[str]
        List of filenames

    Returns
    -------
    pd.DataFrame:
        Pandas Dataframe containing data from all files
    """
    print("WARNING: egauge_csv_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")

    temp_dfs = []
    for file in csv_filenames:
        # each file contains a single variable in this format
        try:
            data = pd.read_csv(file)
        except FileNotFoundError:
            print("File Not Found: ", file)
            return
        except Exception as e:
            print(f"Error reading {file}: {e}")
            continue
        
        if len(data) != 0:
            #prepend modbus prefix MOD_RTU_Nesbit_BTU_17_.Building_DHW_Energy_Total.1713078000
            prefix = file.split('.')[0].split("/")[-1]

            data['time_pt'] = pd.to_datetime(data['Date & Time'], unit='s',  utc=True)
            data['time_pt'] = data['time_pt'].dt.tz_convert('US/Pacific').dt.tz_localize(None)
            data.set_index('time_pt', inplace = True)
            data.drop(columns = 'Date & Time', inplace = True)
            data = data.rename(columns={col: f"{prefix}_{col}".replace(" ","_").replace("*", "_") for col in data.columns})
            #drop null columns
            data = data.dropna(how='all')
            # =======================================================================================================================
            temp_dfs.append(data)

    df = pd.concat(temp_dfs, ignore_index=False)
    
    #note sure if we should be rounding down but best I can do atm
    df.index = df.index.floor('min')

    #group and sort index
    df = df.groupby(df.index).mean()
    
    df.sort_index(inplace = True)
    df_diff = df - df.shift(1)
    df_diff[df.shift(1).isna()] = np.nan
    df_diff.iloc[0] = np.nan

    return df_diff

def skycentrics_api_to_df(config: ConfigManager, startTime: datetime = None, endTime: datetime = None, create_csv : bool = True, time_zone: str = 'US/Pacific'):
    """
    Function connects to the field manager api to pull data and returns a dataframe.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline. The config manager
        must contain information to connect to the api, i.e. the api user name and password as well as
        the device id for the device the data is being pulled from.
    startTime: datetime
        The point in time for which we want to start the data extraction from. This 
        is local time from the data's index. 
    endTime: datetime
        The point in time for which we want to end the data extraction. This 
        is local time from the data's index. 
    create_csv : bool
        create csv files as you process such that API need not be relied upon for reprocessing
    time_zone: str
        The timezone for the indexes in the output dataframe as a string. Must be a string recognized as a 
        time stamp by the pandas tz_localize() function https://pandas.pydata.org/docs/reference/api/pandas.Series.tz_localize.html
        defaults to 'US/Pacific'
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from the API pull with column headers the same as the variable names in the data from the pull
    """
    print("WARNING: skycentrics_api_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    #temporary solution while no date range available
    
    try:
        df = pd.DataFrame()
        temp_dfs = []
        ###############
        if endTime is None:
            endTime = datetime.utcnow()
        if startTime is None:
            startTime = endTime - timedelta(1)
        time_parser = startTime
        while time_parser < endTime:
            time_parse_end = time_parser + timedelta(1)
            start_time_str = time_parser.strftime('%Y-%m-%dT%H:%M:%S')
            end_time_str = time_parse_end.strftime('%Y-%m-%dT%H:%M:%S')
            skycentrics_token, date_str = config.get_skycentrics_token(
                request_str=f'GET /api/devices/{config.api_device_id}/data?b={start_time_str}&e={end_time_str}&g=1 HTTP/1.1',
                date_str=None)
            response = requests.get(f'https://api.skycentrics.com/api/devices/{config.api_device_id}/data?b={start_time_str}&e={end_time_str}&g=1',
                                headers={'Date': date_str, 'x-sc-api-token': skycentrics_token, 'Accept': 'application/gzip'})
            if response.status_code == 200:
                # Decompress the gzip response
                decompressed_data = gzip.decompress(response.content)
                # Parse JSON from decompressed data
                json_data = json.loads(decompressed_data)
                norm_data = pd.json_normalize(json_data, record_path=['sensors'], meta=['time'], meta_prefix='response_')
                if len(norm_data) != 0:
                    norm_data["time_pt"] = pd.to_datetime(norm_data["response_time"], utc=True)

                    norm_data["time_pt"] = norm_data["time_pt"].dt.tz_convert(time_zone)
                    norm_data = pd.pivot_table(norm_data, index="time_pt", columns="id", values="data")
                    # Iterate over the index and round up if necessary (work around for json format from sensors)
                    for i in range(len(norm_data.index)):
                        if norm_data.index[i].minute == 59 and norm_data.index[i].second == 59:
                            norm_data.index.values[i] = norm_data.index[i] + pd.Timedelta(seconds=1)
                    temp_dfs.append(norm_data)
            else:
                print(f"Failed to make GET request. Status code: {response.status_code} {response.json()}")
            time_parser = time_parse_end
        ##############
        if len(temp_dfs) > 0:
            df = pd.concat(temp_dfs, ignore_index=False)
            if create_csv:
                filename = f"{startTime.strftime('%Y%m%d%H%M%S')}.csv"
                original_directory = os.getcwd()
                os.chdir(config.data_directory)
                df.to_csv(filename, index_label='time_pt')
                os.chdir(original_directory)
        else:
            print("No skycentrics data retieved for time frame.")
        return df
        
    except Exception as e:
        print(f"An error occurred: {e}")
        raise e
    # return pd.DataFrame()

def fm_api_to_df(config: ConfigManager, startTime: datetime = None, endTime: datetime = None, create_csv : bool = True) -> pd.DataFrame:
    """
    Function connects to the field manager api to pull data and returns a dataframe.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline. The config manager
        must contain information to connect to the api, i.e. the api user name and password as well as
        the device id for the device the data is being pulled from.
    startTime: datetime
        The point in time for which we want to start the data extraction from. This 
        is local time from the data's index. 
    endTime: datetime
        The point in time for which we want to end the data extraction. This 
        is local time from the data's index. 
    create_csv : bool
        create csv files as you process such that API need not be relied upon for reprocessing
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from the API pull with column headers the same as the variable names in the data from the pull
    """
    print("WARNING: fm_api_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    api_token = config.get_fm_token()
    device_id = config.get_fm_device_id()
    url = f"https://www.fieldpop.io/rest/method/fieldpop-api/deviceDataLog?happn_token={api_token}&deviceID={device_id}"
    if not startTime is None:
        url = f"{url}&startUTCsec={int(startTime.timestamp())}"
    else:
        startTime = datetime(2000, 1, 1, 0, 0, 0)  # Jan 1, 2000
    if not endTime is None:
        url = f"{url}&endUTCsec={int(endTime.timestamp())}"
    else:
        endTime = datetime.now()

    try:
        print(url)
        response = requests.get(url)
        if response.status_code == 200:
            df = pd.DataFrame()
            response = response.json()['data']
            for key, value in response.items():
                for sensor, data in value.items():
                    sensor_object = []
                    # sensor_string = f'{key}_{sensor}'
                    sensor_string = f'{sensor}'
                    for entry in data:
                        sensor_object.append({
                            'time_pt' : entry['time'],
                            sensor_string : entry['value']
                        })
                    df = pd.concat([df, pd.DataFrame(sensor_object)])

            # Convert 'time_pt' to datetime and set as index
            if not df.empty:
                df['time_pt'] = pd.to_datetime(df['time_pt'], unit='s')
                df.set_index('time_pt', inplace=True)
                df = df.sort_index()
                df = df.groupby(df.index).mean()
            if create_csv:
                filename = f"{startTime.strftime('%Y%m%d%H%M%S')}.csv"
                original_directory = os.getcwd()
                os.chdir(config.data_directory)
                df.to_csv(filename, index_label='time_pt')
                os.chdir(original_directory)
            return df
        elif response.status_code == 500:
            json_message = response.json()
            string_to_match = 'The log size is too large - please try again with a smaller date range.'
            if 'error' in json_message and 'message' in json_message['error'] and json_message['error']['message'] == string_to_match:
                if endTime - timedelta(minutes=30) < startTime:
                    # if we can't retrieve less then 30 minutes of data, the dataframe is bust...
                    print(f"Unable to retrieve data for {startTime} - {endTime}")
                    return pd.DataFrame() 
                # Calculate the midpoint between the two datetimes
                time_diff = endTime - startTime
                midpointTime = startTime + time_diff / 2
                # recursively construct the df
                df_1 = fm_api_to_df(config, startTime, midpointTime, create_csv=False)
                df_2 = fm_api_to_df(config, midpointTime, endTime, create_csv=False)
                df = pd.concat([df_1, df_2])
                df = df.sort_index()
                df = df.groupby(df.index).mean()
                if create_csv:
                    filename = f"{startTime.strftime('%Y%m%d%H%M%S')}.csv"
                    original_directory = os.getcwd()
                    os.chdir(config.data_directory)
                    df.to_csv(filename, index_label='time_pt')
                    os.chdir(original_directory)
                return df
            
        print(f"Failed to make GET request. Status code: {response.status_code} {response.json()}")
        return None
    except Exception as e:
        print(f"An error occurred: {e}")
        return None
    
def pull_egauge_data(config: ConfigManager, eGauge_ids: list, eGauge_usr : str, eGauge_pw : str, num_days : int = 2):
    """
    Download raw eGauge data files from eGauge devices via wget.

    .. deprecated::
        Use :func:`central_extract_function` instead.
    """
    print("WARNING: pull_egauge_data() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    original_directory = os.getcwd()
    os.chdir(config.data_directory)
    num_rows = 1400 * num_days
    try:
        for eGauge_id in eGauge_ids:
            filename = f"{eGauge_id}.{datetime.today().date().strftime('%Y%m%d%H%M%S')}.csv"
            cmd = f"wget --no-check-certificate -O {filename} \"https://egauge{eGauge_id}.egaug.es/cgi-bin/egauge-show?c&m&s=0&n={num_rows}\" --user={eGauge_usr} --password={eGauge_pw}"

            # Running the shell command
            subprocess.run(cmd, shell=True)
    except Exception as e:
        print(f"Could not download new data from eGauge device: {e}")

    os.chdir(original_directory)

def licor_cloud_api_to_df(config: ConfigManager, startTime: datetime = None, endTime: datetime = None, create_csv : bool = True) -> pd.DataFrame:
    """
    Connects to the LI-COR Cloud API to pull sensor data and returns a dataframe.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    The function queries the LI-COR Cloud API for sensor data within the specified time range.
    Each sensor's data is returned as a separate column in the dataframe, indexed by timestamp.

    Parameters
    ----------
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline. The config manager
        must contain the api_token and api_device_id (device serial number) for authentication
        with the LI-COR Cloud API.
    startTime : datetime
        The start time for data extraction. If None, defaults to 28 hours before endTime.
    endTime : datetime
        The end time for data extraction. If None, defaults to the current time.
    create_csv : bool
        If True, saves the extracted data to a CSV file in the data directory (default True).

    Returns
    -------
    pd.DataFrame:
        Pandas DataFrame with sensor serial numbers as column headers and timestamps as the index.
        The index is in UTC and may need to be converted to the appropriate timezone.
        Returns an empty DataFrame if the API call fails.
    """
    print("WARNING: licor_cloud_api_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    df = pd.DataFrame()
    api_device_id = config.api_device_id
    if endTime is None:
        endTime = datetime.now()
    if startTime is None:
        # 28 hours to ensure encapsulation of last day
        startTime = endTime - timedelta(hours=28)

    url = f'https://api.licor.cloud/v2/data'
    token = config.api_token
    params = {
        'deviceSerialNumber': api_device_id,
        'startTime': f'{int(startTime.timestamp())*1000}',
        'endTime': f'{int(endTime.timestamp())*1000}'
    }
    # Headers
    headers = {
        'accept': 'application/json',
        'Authorization': f'Bearer {token}'
    }

    try:
        response = requests.get(url, headers=headers, params=params)
        if response.status_code == 200:
            response_json = response.json()
            data = {}
            if 'sensors' in response_json.keys():
                for sensor in response_json['sensors']:
                    sensor_id = sensor['sensorSerialNumber']
                    for measurement in sensor.get('data', []):
                        try:
                            records = measurement.get('records', [])
                            series = pd.Series(
                                data={record[0]: _get_float_value(record[1]) for record in records}
                            )
                            data[sensor_id] = series
                        except:
                            print(f"Could not convert {sensor_id} values to floats.")
            df = pd.DataFrame(data)
            df.index = pd.to_datetime(df.index, unit='ms')
            df = df.sort_index()
        else:
            print(f"Failed to make GET request. Status code: {response.status_code} {response.json()}")
            df = pd.DataFrame()
    except Exception as e:
        traceback.print_exc()
        print(f"An error occurred: {e}")
        df = pd.DataFrame()
    # save to file
    if create_csv:
        filename = f"{startTime.strftime('%Y%m%d%H%M%S')}.csv"
        original_directory = os.getcwd()
        os.chdir(config.data_directory)
        df.to_csv(filename, index_label='time_pt')
        os.chdir(original_directory)
    return df

def tb_api_to_df(config: ConfigManager, startTime: datetime = None, endTime: datetime = None, create_csv : bool = True, query_hours : float = 1,
                 sensor_keys : list = [], seperate_keys : bool = False, device_id_overwrite : str = None, csv_prefix : str = ""):
    """
    Function connects to the things board manager api to pull data and returns a dataframe.

    .. deprecated::
        Use :func:`central_extract_function` instead.

    Parameters
    ----------
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline. The config manager
        must contain information to connect to the api, i.e. the api user name and password as well as
        the device id for the device the data is being pulled from.
    startTime: datetime
        The point in time for which we want to start the data extraction from. This 
        is local time from the data's index. 
    endTime: datetime
        The point in time for which we want to end the data extraction. This 
        is local time from the data's index. 
    create_csv : bool
        create csv files as you process such that API need not be relied upon for reprocessing
    query_hours : float
        number of hours to query at a time from ThingsBoard API

    device_id_overwrite : str
        Overwrites device ID for API pull
    csv_prefix : str
        prefix to add to the csv title
    
    Returns
    ------- 
    pd.DataFrame: 
        Pandas Dataframe containing data from the API pull with column headers the same as the variable names in the data from the pull.
        Will return with index in UTC so needs to be converted after to appropriate timezone
    """
    print("WARNING: tb_api_to_df() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    df = pd.DataFrame()
    api_device_id = device_id_overwrite if not device_id_overwrite is None else config.api_device_id
    if len(sensor_keys) <= 0:
        token = config.get_thingsboard_token()
        key_list = _get_tb_keys(token, api_device_id)
        if len(key_list) <= 0:
            raise Exception(f"No sensors available at ThingsBoard site with id {api_device_id}")
        return tb_api_to_df(config, startTime, endTime, create_csv, query_hours, key_list, seperate_keys, device_id_overwrite, csv_prefix)
    if seperate_keys:
        df_list = []
        for sensor_key in sensor_keys:
            df_list.append(tb_api_to_df(config, startTime, endTime, False, query_hours, [sensor_key], False, device_id_overwrite, csv_prefix))
        df = pd.concat(df_list)
    else:    
    # not seperate_keys:
        if endTime is None:
            endTime = datetime.now()
        if startTime is None:
            # 28 hours to ensure encapsulation of last day
            startTime = endTime - timedelta(hours=28)

        if endTime - timedelta(hours=query_hours) > startTime:
            time_diff = endTime - startTime
            midpointTime = startTime + time_diff / 2
            df_1 = tb_api_to_df(config, startTime, midpointTime, query_hours=query_hours, sensor_keys=sensor_keys, create_csv=False, device_id_overwrite = device_id_overwrite)#True if startTime >= datetime(2025,7,13,9) and startTime <= datetime(2025,7,13,10) else csv_pass_down)
            df_2 = tb_api_to_df(config, midpointTime, endTime, query_hours=query_hours, sensor_keys=sensor_keys,create_csv=False, device_id_overwrite = device_id_overwrite)#True if endTime >= datetime(2025,7,13,9) and endTime <= datetime(2025,7,13,10) else csv_pass_down)
            df = pd.concat([df_1, df_2])
            df = df.sort_index()
            df = df.groupby(df.index).mean()
        else:
            url = f'https://thingsboard.cloud/api/plugins/telemetry/DEVICE/{api_device_id}/values/timeseries'
            token = config.get_thingsboard_token()
            key_string = ','.join(sensor_keys)
            params = {
                'keys': key_string,
                'startTs': f'{int(startTime.timestamp())*1000}',
                'endTs': f'{int(endTime.timestamp())*1000}',
                'orderBy': 'ASC',
                'useStrictDataTypes': 'false',
                'interval' : '0',
                'agg' : 'NONE'
            }
            # Headers
            headers = {
                'accept': 'application/json',
                'X-Authorization': f'Bearer {token}'
            }

            try:
                response = requests.get(url, headers=headers, params=params)
                if response.status_code == 200:
                    response_json = response.json()
                        
                    data = {}
                    for key, records in response_json.items():
                        try:
                            series = pd.Series(
                                data={record['ts']: _get_float_value(record['value'])  for record in records}
                            )
                            data[key] = series
                        except:
                            print_statement = f"Could not convert {key} values to floats."
                            print(print_statement)
                    df = pd.DataFrame(data)
                    df.index = pd.to_datetime(df.index, unit='ms')
                    df = df.sort_index()
                else:
                    print(f"Failed to make GET request. Status code: {response.status_code} {response.json()}")
                    df = pd.DataFrame()
            except Exception as e:
                traceback.print_exc()
                print(f"An error occurred: {e}")
                df = pd.DataFrame()
    # save to file
    if create_csv:
        filename = f"{csv_prefix}{startTime.strftime('%Y%m%d%H%M%S')}.csv"
        original_directory = os.getcwd()
        os.chdir(config.data_directory)
        df.to_csv(filename, index_label='time_pt')
        os.chdir(original_directory)
    return df
    
def _get_float_value(value):
    """
    Convert a value to float, returning ``None`` if conversion fails.

    Parameters
    ----------
    value : object
        The value to convert.  Typically a string or numeric type returned
        from an API response.

    Returns
    -------
    float or None
        The float representation of ``value``, or ``None`` if the value
        cannot be cast to float (e.g. ``None``, empty string, or
        non-numeric text).
    """
    try:
        ret_val = float(value)
        return ret_val
    except (ValueError, TypeError):
        return None
    
def _get_tb_keys(token : str, api_device_id : str) -> List[str]:
    url = f'https://thingsboard.cloud/api/plugins/telemetry/DEVICE/{api_device_id}/keys/timeseries'

    # Headers
    headers = {
        'accept': 'application/json',
        'X-Authorization': f'Bearer {token}'
    }

    try:
        response = requests.get(url, headers=headers)
        if response.status_code == 200:
            return response.json()
            
        print(f"Failed to make GET request. Status code: {response.status_code} {response.json()}")
        return []
    except Exception as e:
        print(f"An error occurred: {e}")
        return []
    
def get_sub_dirs(dir: str) -> List[str]:
    """
    Function takes in a directory and returns a list of the paths to all immediate subfolders in that directory. 
    This is used when multiple sites are being ran in same pipeline. 

    Parameters
    ---------- 
    dir : str
        Directory as a string.

    Returns
    ------- 
    List[str]: 
        List of paths to subfolders.
    """ 
    directories = []
    try:
        for name in os.listdir(dir):
            path = os.path.join(dir, name)
            if os.path.isdir(path):
                directories.append(path + "/")
    except FileNotFoundError:
        print("Folder not Found: ", dir)
        return
    return directories

def excel_to_csv(excel_folder_path : str, csv_folder_path : str, excel_date_format : str = '%m/%d/%Y %I:%M:%S %p'):
    """
    Combines all Excel files (.xlsx or .xls) in a folder into a single CSV file sorted by timestamp.
    The output CSV is named after the earliest timestamp found across all files.

    Expects each Excel file to contain a 'Time stamp' column in the format excel_date_format.
    All files are concatenated, sorted by 'Time stamp', and written to a single CSV in csv_folder_path.

    Parameters
    ----------
    excel_folder_path : str
        Path to the folder containing the Excel files to combine.
    csv_folder_path : str
        Path to the folder where the output CSV file will be written.
        The output filename is derived from the earliest timestamp (e.g., '20220101010000.csv').
    excel_date_format : str
        expected format of 'Time stamp' column in excel doc
    """
    dfs = []
    for filename in os.listdir(excel_folder_path):
        if filename.endswith('.xlsx') or filename.endswith('.xls'):
            filepath = os.path.join(excel_folder_path, filename)
            df = pd.read_excel(filepath)
            dfs.append(df)
    if not dfs:
        print(f"No Excel files found in {excel_folder_path}")
        return
    combined = pd.concat(dfs, ignore_index=True)
    combined['Time stamp'] = pd.to_datetime(combined['Time stamp'], format=excel_date_format)
    combined = combined.sort_values('Time stamp').reset_index(drop=True)
    startTime = combined['Time stamp'].min()
    output_filename = f"{startTime.strftime('%Y%m%d%H%M%S')}.csv"
    output_path = os.path.join(csv_folder_path, output_filename)
    combined.to_csv(output_path, index=False)
    print(f"Saved combined CSV to {output_path}")

def _get_lat_and_long(config : ConfigManager) -> [float, float]:
    db_connection, db_cursor = config.connect_siteConfig_db()
    table_config_dict = config.get_db_table_info(["minute"])
    latitude, longitude = None, None
    try:
        db_cursor.execute(
            f"SELECT zip_code FROM site WHERE site_name = '{table_config_dict['minute']['table_name']}' AND NOT zip_code IS NULL LIMIT 1;")
        zip_code_data = pd.DataFrame(db_cursor.fetchall())
        if len(zip_code_data.index) > 0:
            zip_code = zip_code_data[0][0]
            print(f"Zip code for site retrieved: {zip_code}")
            csv_path = os.path.join(os.path.dirname(__file__), 'zip_to_lat_long.csv')
            with open(csv_path, 'r') as csv_file:
                reader = csv.DictReader(csv_file)
                for row in reader:
                    if int(row['zip']) == int(zip_code):
                        latitude = float(row['lattitude'])
                        longitude = float(row['longitude'])
                        break
            if latitude is None and longitude is None:
                print(f"Zip code {zip_code} not found in datapipeline package zip code repository.")
        else:
            print(f"No available zipcode for {table_config_dict['minute']['table_name']}. Cannot retrieve OAT data")
    except mysqlerrors.Error:
        print("Unable to find zip code in database.")

    db_cursor.close()
    db_connection.close()

    return latitude, longitude

def get_OAT_open_meteo(lat: float, long: float, start_date: datetime, end_date: datetime = None, time_zone: str = "America/Los_Angeles",
                       use_noaa_names : bool = True) -> pd.DataFrame:
    if end_date is None:
        end_date = datetime.today() - timedelta(1)
    # datetime.today().date().strftime('%Y%m%d%H%M%S')
    start_date_str = start_date.date().strftime('%Y-%m-%d')
    end_date_str = end_date.date().strftime('%Y-%m-%d')
    print(f"Getting Open Meteo data for {start_date_str} to {end_date_str}")
    try:
        openmeteo = openmeteo_requests.Client()
        
        url = "https://archive-api.open-meteo.com/v1/archive"
        params = {
            "latitude": lat,
            "longitude": long,
            "start_date": start_date_str,
            "end_date": end_date_str,
            "hourly": "temperature_2m",
            "temperature_unit": "fahrenheit",
            "timezone": time_zone,
        }
        responses = openmeteo.weather_api(url, params=params)

        # Process first location. Add a for-loop for multiple locations or weather models
        response = responses[0]

        # Process hourly data. The order of variables needs to be the same as requested.
        hourly = response.Hourly()
        hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()

        hourly_data = {"time_pt": pd.date_range(
            start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
            end =  pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
            freq = pd.Timedelta(seconds = hourly.Interval()),
            inclusive = "left"
        )}

        hourly_data["temperature_2m"] = hourly_temperature_2m
        hourly_data["time_pt"] = hourly_data["time_pt"].tz_convert(time_zone).tz_localize(None)

        hourly_data = pd.DataFrame(hourly_data)
        hourly_data.set_index('time_pt', inplace = True)

        if use_noaa_names:
            hourly_data = hourly_data.rename(columns = {'temperature_2m':'airTemp_F'})
            hourly_data['dewPoint_F'] = None

        # Convert float32 to float64 for SQL database compatibility
        for col in hourly_data.select_dtypes(include=['float32']).columns:
            hourly_data[col] = hourly_data[col].astype('float64')

        return hourly_data
    except Exception as e:
        print(f'Could not get OAT data: {e}')
        return pd.DataFrame()


def get_noaa_data(station_names: List[str], config : ConfigManager, station_ids : dict = {}) -> dict:
    """
    Function will take in a list of station names and will return a dictionary where the key is the station name and the value is a dataframe with the parsed weather data.

    Parameters
    ---------- 
    station_names : List[str]
        List of Station Names
    config : ecopipeline.ConfigManager
        The ConfigManager object that holds configuration data for the pipeline
    
    Returns
    -------
    dict: 
        Dictionary with key as Station Name and Value as DF of Parsed Weather Data
    """
    print("WARNING: get_noaa_data() will be deprecated in future versions. Please amend pipeline to use central_extract_function() instead.")
    #TODO swap out for this if empty: https://open-meteo.com/en/docs/historical-weather-api?start_date=2025-12-29&latitude=47.6&longitude=-122.33&temperature_unit=fahrenheit&end_date=2026-01-04
    formatted_dfs = {}
    weather_directory = config.get_weather_dir_path()
    noaa_retrieved = False
    try:
        noaa_dictionary = _get_noaa_dictionary(weather_directory)
        if len(station_ids.keys()) == 0:
            station_ids = {noaa_dictionary[station_name]
                : station_name for station_name in station_names if station_name in noaa_dictionary}
        noaa_filenames = _download_noaa_data(station_ids, weather_directory)
        noaa_dfs = _convert_to_df(station_ids, noaa_filenames, weather_directory)
        formatted_dfs = _format_df(station_ids, noaa_dfs)
        for station_name in station_names:
            df = formatted_dfs[station_name]
            if not df.empty:
                max_idx = df.index.max()
                if max_idx >= datetime.now() - timedelta(days=7):
                    last_row = df.loc[max_idx]
                    if last_row.notna().any() and not all(v is None for v in last_row):
                        noaa_retrieved = True
                        break
    except:
        # temporary solution for NOAA ftp not including 2025
        noaa_df = pd.DataFrame(index=pd.date_range(start='2025-01-01', periods=10, freq='h'))
        noaa_df['conditions'] = None
        noaa_df['airTemp_F'] = None
        noaa_df['dewPoint_F'] = None
        for station_name in station_names:
            formatted_dfs[station_name] = noaa_df
        print("Unable to collect NOAA data for timeframe")

    if not noaa_retrieved:
        print("No NOAA data available. Attempting to retrieve data from Open Meteo. Defaulting to last week time frame.")
        db_connection, db_cursor = config.connect_siteConfig_db()
        table_config_dict = config.get_db_table_info(["minute"])
    
        try:
            db_cursor.execute(
                f"SELECT zip_code FROM site WHERE site_name = '{table_config_dict['minute']['table_name']}' LIMIT 1;")
            zip_code_data = pd.DataFrame(db_cursor.fetchall())
            if len(zip_code_data.index) > 0:
                zip_code = zip_code_data[0][0]
                print(f"Zip code for site retrieved: {zip_code}")
                csv_path = os.path.join(os.path.dirname(__file__), 'zip_to_lat_long.csv')
                latitude, longitude = None, None
                with open(csv_path, 'r') as csv_file:
                    reader = csv.DictReader(csv_file)
                    for row in reader:
                        if int(row['zip']) == int(zip_code):
                            latitude = float(row['lattitude'])
                            longitude = float(row['longitude'])
                            break
                if latitude is not None and longitude is not None:
                    # default to last week of data
                    # TODO use actual time frame and use appropriate time zones
                    end_time = datetime.today()
                    start_time = end_time - timedelta(7)
                    open_meteo_df = get_OAT_open_meteo(latitude, longitude, start_time, end_time)
                    for station_name in station_names:
                        formatted_dfs[station_name] = open_meteo_df
                else:
                    print(f"Zip code {zip_code} not found in datapipeline package zip code repository.")
            else:
                print(f"No available zipcode for {table_config_dict['minute']['table_name']}. Cannot retrieve OAT data")
        except mysqlerrors.Error:
            print("Unable to find zip code in database.")

        db_cursor.close()
        db_connection.close()

    return formatted_dfs


def _format_df(station_ids: dict, noaa_dfs: dict) -> dict:
    """
    Function will take a list of station ids and a dictionary of filename and the respective file stored in a dataframe. 
    The function will return a dictionary where the key is the station id and the value is a dataframe for that station.

    Args: 
        station_ids (dict): Dictionary of station_ids,
        noaa_dfs (dict): dictionary of filename and the respective file stored in a dataframe
    Returns: 
        dict: Dictionary where the key is the station id and the value is a dataframe for that station
    """
    formatted_dfs = {}
    for value1 in station_ids.keys():
        # Append all DataFrames with the same station_id
        temp_df = pd.DataFrame(columns=['year', 'month', 'day', 'hour', 'airTemp', 'dewPoint',
                               'seaLevelPressure', 'windDirection', 'windSpeed', 'conditions', 'precip1Hour', 'precip6Hour'])
        for key, value in noaa_dfs.items():
            if key.startswith(value1):
                temp_df = pd.concat([temp_df, value], ignore_index=True)

        # Do unit Conversions
        # Convert all -9999 into N/A
        temp_df = temp_df.replace(-9999, np.nan)

        # Convert tz from UTC to PT and format: Y-M-D HR:00:00
        temp_df["time"] = pd.to_datetime(
            temp_df[["year", "month", "day", "hour"]])
        temp_df["time"] = temp_df["time"].dt.tz_localize("UTC").dt.tz_convert('US/Pacific')

        # Convert airtemp, dewpoint, sealevelpressure, windspeed
        temp_df["airTemp_F"] = temp_df["airTemp"].apply(temp_c_to_f)
        temp_df["dewPoint_F"] = temp_df["dewPoint"].apply(temp_c_to_f)
        temp_df["seaLevelPressure_mb"] = temp_df["seaLevelPressure"].apply(
            divide_num_by_ten)
        temp_df["windSpeed_kts"] = temp_df["windSpeed"].apply(
            windspeed_mps_to_knots)

        # Convert precip
        temp_df["precip1Hour_mm"] = temp_df["precip1Hour"].apply(
            precip_cm_to_mm)
        temp_df["precip6Hour_mm"] = temp_df["precip6Hour"].apply(
            precip_cm_to_mm)

        # Match case conditions
        temp_df["conditions"] = temp_df["conditions"].apply(
            conditions_index_to_desc)

        # Rename windDirections
        temp_df["windDirection_deg"] = temp_df["windDirection"]

        # Drop columns that were replaced
        temp_df = temp_df.drop(["airTemp", "dewPoint", "seaLevelPressure", "windSpeed", "precip1Hour",
                               "precip6Hour", "year", "month", "day", "hour", "windDirection"], axis=1)

        temp_df.set_index(["time"], inplace=True)
        # Save df in dict
        formatted_dfs[station_ids[value1]] = temp_df

    return formatted_dfs


def _get_noaa_dictionary(weather_directory : str) -> dict:
    """
    This function downloads a dictionary of equivalent station id for each station name

    Args: 
        weather_directory : str 
            the directory that holds NOAA weather data files. Should not contain an ending "/" (e.g. "full/path/to/pipeline/data/weather")

    Returns: 
        dict: Dictionary of station id and corrosponding station name
    """

    if not os.path.isdir(weather_directory):
        os.makedirs(weather_directory)

    filename = "isd-history.csv"
    hostname = f"ftp.ncdc.noaa.gov"
    wd = f"/pub/data/noaa/"
    try:
        ftp_server = FTP(hostname)
        ftp_server.login()
        ftp_server.cwd(wd)
        ftp_server.encoding = "utf-8"
        with open(f"{weather_directory}/{filename}", "wb") as file:
            ftp_server.retrbinary(f"RETR {filename}", file.write)
        ftp_server.quit()
    except:
        print("FTP ERROR: Could not download weather dictionary")

    isd_directory = f"{weather_directory}/isd-history.csv"
    if not os.path.exists(isd_directory):
        print(f"File path '{isd_directory}' does not exist.")
        sys.exit()

    isd_history = pd.read_csv(isd_directory, dtype=str)
    isd_history["USAF_WBAN"] = isd_history['USAF'].str.cat(
        isd_history['WBAN'], sep="-")
    df_id_usafwban = isd_history[["ICAO", "USAF_WBAN"]]
    df_id_usafwban = df_id_usafwban.drop_duplicates(
        subset=["ICAO"], keep='first')
    noaa_dict = df_id_usafwban.set_index('ICAO').to_dict()['USAF_WBAN']
    return noaa_dict


def _download_noaa_data(stations: dict, weather_directory : str) -> List[str]:
    """
    This function takes in a list of the stations and downloads the corrosponding NOAA weather data via FTP and returns it in a List of filenames

    Args: 
        stations : dict)
            dictionary of station_ids who's data needs to be downloaded
        weather_directory : str 
            the directory that holds NOAA weather data files. Should not contain an ending "/" (e.g. "full/path/to/pipeline/data/weather")
    Returns: 
        List[str]: List of filenames that were downloaded
    """
    noaa_filenames = list()
    year_end = datetime.today().year

    try:
        hostname = f"ftp.ncdc.noaa.gov"
        ftp_server = FTP(hostname)
        ftp_server.login()
        ftp_server.encoding = "utf-8"
    except:
        print("FTP ERROR")
        return
    # Download files for each station from 2010 till present year
    for year in range(2010, year_end + 1):
        # Set FTP credentials and connect
        wd = f"/pub/data/noaa/isd-lite/{year}/"
        ftp_server.cwd(wd)
        # Download all files and save as station_year.gz in /data/weather
        for station in stations.keys():
            if not os.path.isdir(f"{weather_directory}/{stations[station]}"):
                os.makedirs(f"{weather_directory}/{stations[station]}")
            filename = f"{station}-{year}.gz"
            noaa_filenames.append(filename)
            file_path = f"{weather_directory}/{stations[station]}/{filename}"
            # Do not download if the file already exists
            if (os.path.exists(file_path) == False) or (year == year_end):
                with open(file_path, "wb") as file:
                    ftp_server.retrbinary(f"RETR {filename}", file.write)
            else:
                print(file_path, " exists")
    ftp_server.quit()
    return noaa_filenames


def _convert_to_df(stations: dict, noaa_filenames: List[str], weather_directory : str) -> dict:
    """
    Gets the list of downloaded filenames and imports the files and converts it to a dictionary of DataFrames

    Args: 
        stations : dict 
            Dict of stations 
        noaa_filenames : List[str]
            List of downloaded filenames
        weather_directory : str 
            the directory that holds NOAA weather data files. Should not contain an ending "/" (e.g. "full/path/to/pipeline/data/weather")
    Returns: 
        dict: Dictionary where key is filename and value is dataframe for the file
    """
    noaa_dfs = []
    for station in stations.keys():
        for filename in noaa_filenames:
            table = _gz_to_df(
                f"{weather_directory}/{stations[station]}/{filename}")
            table.columns = ['year', 'month', 'day', 'hour', 'airTemp', 'dewPoint', 'seaLevelPressure',
                             'windDirection', 'windSpeed', 'conditions', 'precip1Hour', 'precip6Hour']
            noaa_dfs.append(table)
    noaa_dfs_dict = dict(zip(noaa_filenames, noaa_dfs))
    return noaa_dfs_dict


def _gz_to_df(filename: str) -> pd.DataFrame:
    """
    Opens the file and returns it as a pd.DataFrame

    Args: 
        filename (str): String of filename to be converted
    Returns: 
        pd.DataFrame: DataFrame of the corrosponding file
    """
    with gzip.open(filename) as data:
        # delim_whitespace was removed in pandas 3.0; sep='\s+' is the replacement
        table = pd.read_table(data, header=None, sep=r'\s+')
    return table
