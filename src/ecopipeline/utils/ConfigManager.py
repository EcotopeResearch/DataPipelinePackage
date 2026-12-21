import configparser
import os
import mysql.connector
import mysql.connector.cursor
import requests
from datetime import datetime, timedelta
import base64
import hashlib
import hmac
import pandas as pd
import re
from .ColorManager import ColorManager

class ConfigManager:
    """Manage configuration, directory paths, database credentials, and API tokens for a data pipeline.

    Reads a ``config.ini`` file to populate connection and directory settings.
    Optionally remaps Windows-style drive letters to POSIX paths when running on
    Ecotope's server infrastructure.

    Parameters
    ----------
    config_file_path : str, optional
        Path to the ``config.ini`` file for the pipeline
        (e.g. ``"full/path/to/config.ini"``). Must contain login information
        for the MySQL database where data is to be loaded. Defaults to
        ``"config.ini"``.
    input_directory : str, optional
        Path to the input directory for the pipeline
        (e.g. ``"full/path/to/pipeline/input/"``). Defaults to the value
        defined in the ``[input]`` section of the config file.
    output_directory : str, optional
        Path to the output directory for the pipeline
        (e.g. ``"full/path/to/pipeline/output/"``). Defaults to the value
        defined in the ``[output]`` section of the config file.
    data_directory : str, optional
        Path to the data directory for the pipeline
        (e.g. ``"full/path/to/pipeline/data/"``). Defaults to the value
        defined in the ``[data]`` section of the config file.
    eco_file_structure : bool, optional
        Set to ``True`` when the pipeline runs on Ecotope's server so that
        Windows drive-letter prefixes (``R:``, ``F:``) are remapped to the
        correct POSIX mount points. Defaults to ``False``.
    use_dev_config_db : bool, optional
        Set to True to use the 'dev_SiteConfig' database for configuration details instead of the 'SiteConfig' database

    Attributes
    ----------
    config_directory : str
        Resolved path to the ``config.ini`` file.
    input_directory : str
        Resolved path to the pipeline input directory.
    output_directory : str
        Resolved path to the pipeline output directory.
    data_directory : str
        Resolved path to the pipeline data directory.
    api_usr : str or None
        API username read from the config file, if present.
    api_pw : str or None
        API password read from the config file, if present.
    api_token : str or None
        API token read from the config file, if present.
    api_secret : str or None
        API secret read from the config file, if present.
    api_device_id : str or None
        API device ID read from the config file, if present.
    api_host : str or None
        Address of a Pi monitoring unit's data interface, read from the config
        file if present.
    api_port : int or None
        Port of a Pi monitoring unit's data interface. Defaults to ``5002``
        when ``api_host`` is set without ``api_port``.
    db_connection_info : dict
        Dictionary containing ``user``, ``password``, ``host``, and
        ``database`` keys used to open MySQL connections.

    Raises
    ------
    Exception
        If ``config_file_path`` does not exist on the filesystem.
    Exception
        If the ``[input]`` section or its ``directory`` key is missing from
        the config file.
    Exception
        If the ``[output]`` section or its ``directory`` key is missing from
        the config file.
    Exception
        If the ``[data]`` section is missing or contains no recognised data
        source configuration.
    Exception
        If any of the resolved directory paths do not exist on the filesystem.
    """
    def __init__(self, config_file_path : str = "config.ini", input_directory : str = None, output_directory : str = None, data_directory : str = None, eco_file_structure : bool = False,
                 use_dev_config_db : bool = False):
        print(f"<<<==================== CONFIGMANAGER INITIALIZED AT {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ====================>>>")
        
        os.chdir(os.getcwd())
        
        self.config_directory = config_file_path
        self.use_dev_config_db = use_dev_config_db

        if not os.path.exists(self.config_directory):
            raise Exception(f"File path '{self.config_directory}' does not exist.")

        configure = configparser.ConfigParser()
        configure.read(self.config_directory)

        # Directories are saved in config.ini with a relative directory to working directory
        self.input_directory = input_directory
        if self.input_directory is None:
            if 'input' in configure and 'directory' in configure['input']:
                self.input_directory = configure.get('input', 'directory')
            else:
                raise Exception('input section missing or incomplete in configuration file.')
        self.output_directory = output_directory
        if self.output_directory is None:
            if 'input' in configure and 'directory' in configure['output']:
                self.output_directory = configure.get('output', 'directory')
            else:
                raise Exception('output section missing or incomplete in configuration file.')
        self.data_directory = data_directory
        self.api_usr = None
        self.api_pw = None
        self.api_token = None
        self.api_secret = None
        self.api_device_id = None
        self.api_host = None
        self.api_port = None
        if self.data_directory is None:
            configured_data_method = False
            if 'data' in configure:
                if 'directory' in configure['data']:
                    self.data_directory = configure.get('data', 'directory')
                    configured_data_method = True
                if 'fieldManager_api_usr' in configure['data'] and 'fieldManager_api_pw' in configure['data'] and 'fieldManager_device_id' in configure['data']:
                    # LEGACY, Remove when you can
                    self.api_usr = configure.get('data', 'fieldManager_api_usr')
                    self.api_pw = configure.get('data', 'fieldManager_api_pw')
                    self.api_device_id = configure.get('data','fieldManager_device_id')
                    configured_data_method = True
                elif 'api_usr' in configure['data'] and 'api_pw' in configure['data'] and 'device_id' in configure['data']:
                    self.api_usr = configure.get('data', 'api_usr')
                    self.api_pw = configure.get('data', 'api_pw')
                    self.api_device_id = configure.get('data','device_id')
                    configured_data_method = True
                elif 'api_token' in configure['data'] and 'api_host' in configure['data']:
                    # Pi monitoring unit data interface: addressed by host and port, no device id
                    self.api_token = configure.get('data', 'api_token')
                    self.api_host = configure.get('data', 'api_host')
                    self.api_port = configure.getint('data', 'api_port', fallback=5002)
                    configured_data_method = True
                elif 'api_token' in configure['data']:
                    self.api_token = configure.get('data', 'api_token')
                    if 'api_secret' in configure['data']:
                        self.api_secret = configure.get('data', 'api_secret')
                    self.api_device_id = configure.get('data','device_id')
                    configured_data_method = True
            if not configured_data_method:
                raise Exception('data configuration section missing or incomplete in configuration file.')

        # If working on compute3, change directory (Ecotope specific)
        if eco_file_structure and os.name == 'posix':
            if self.input_directory[:2] == 'R:':
                self.input_directory = '/storage/RBSA_secure' + self.input_directory[2:]
                self.output_directory = '/storage/RBSA_secure' + self.output_directory[2:]
                self.data_directory = '/storage/RBSA_secure' + self.data_directory[2:]
            elif self.input_directory[:2] == 'F:':
                self.input_directory = '/storage/CONSULT' + self.input_directory[2:]
                self.output_directory = '/storage/CONSULT' + self.output_directory[2:]
                self.data_directory = '/storage/CONSULT' + self.data_directory[2:]

        directories = [self.input_directory, self.output_directory, self.data_directory]
        for directory in directories:
            if not os.path.isdir(directory):
                raise Exception(f"File path '{directory}' does not exist, check directories in config.ini.")
            
        self.db_connection_info = {
                'user': configure.get('database', 'user'),
                'password': configure.get('database', 'password'),
                'host': configure.get('database', 'host'),
                'database': configure.get('database', 'database')
            }

        # Cached rows of this site's SiteConfig field table; see get_fields_config_df()
        self._fields_config_df = None
    
    def get_var_names_path(self) -> str:
        """Return the full path to the ``Variable_Names.csv`` file.

        The file is expected to reside directly inside the pipeline's input
        directory (e.g. ``"full/path/to/pipeline/input/Variable_Names.csv"``).

        Returns
        -------
        str
            Absolute path to ``Variable_Names.csv``.
        """
        return f"{self.input_directory}Variable_Names.csv"
    
    def get_var_names_df(self) -> pd.DataFrame:
        variable_names_path = self.get_var_names_path()
        variable_data = pd.DataFrame()
        try:
            variable_data = pd.read_csv(variable_names_path)
        except UnicodeDecodeError:
            variable_data = pd.read_csv(variable_names_path,encoding='latin-1')
        except FileNotFoundError:
            raise Exception("File Not Found: "+ variable_names_path)
        return variable_data

    def get_event_log_path(self) -> str:
        """Return the full path to the ``Event_Log.csv`` file.

        The file is expected to reside directly inside the pipeline's input
        directory (e.g. ``"full/path/to/pipeline/input/Event_Log.csv"``).

        Returns
        -------
        str
            Absolute path to ``Event_Log.csv``.
        """
        return f"{self.input_directory}Event_Log.csv"

    def get_weather_dir_path(self) -> str:
        """Return the path to the directory that holds NOAA weather data files.

        The directory is expected to reside directly inside the pipeline's data
        directory (e.g. ``"full/path/to/pipeline/data/weather"``).

        Returns
        -------
        str
            Path to the ``weather`` subdirectory within the data directory.
        """
        return f"{self.data_directory}weather"
    
    def get_db_table_info(self, table_headers : list) -> dict:
        """Read table configuration from the config file and return a combined info dict.

        For each header in ``table_headers``, the corresponding ``table_name``
        value is read from the matching section of ``config.ini``. The name of
        the configured database is also included in the result under the key
        ``"database"``.

        Parameters
        ----------
        table_headers : list
            Section headers from ``config.ini`` whose ``table_name`` values
            should be retrieved. Each entry must exactly match a section name
            in the config file.

        Returns
        -------
        dict
            A dictionary mapping each header to a nested dict with a
            ``"table_name"`` key, plus a top-level ``"database"`` key
            containing the database name from the stored connection info.
        """

        db_table_info = {}
        if len(table_headers) > 0:
            configure = configparser.ConfigParser()
            configure.read(self.config_directory)
            db_table_info = {header: {"table_name": configure.get(header, 'table_name')} for header in table_headers}
        db_table_info["database"] = self.db_connection_info["database"]

        print(f"Successfully fetched configuration information from file path {self.config_directory}.")
        return db_table_info
    
    def get_table_name(self, header: str) -> str:
        """Return the ``table_name`` value for the given config file section.

        Parameters
        ----------
        header : str
            Section header in ``config.ini`` whose ``table_name`` value should
            be retrieved.

        Returns
        -------
        str
            The ``table_name`` value found under the specified section.
        """
        configure = configparser.ConfigParser()
        configure.read(self.config_directory)

        return configure.get(header, 'table_name')
    
    def get_db_name(self) -> str:
        """Return the name of the database that data will be uploaded to.

        Returns
        -------
        str
            The database name from the stored connection info.
        """
        return self.db_connection_info['database']
    
    def get_site_name(self, config_key : str = "minute") -> str:
        """Return the site name derived from the configured minute-table name.

        The site name is read as the ``table_name`` value from the section
        identified by ``config_key`` in ``config.ini``.

        Parameters
        ----------
        config_key : str, optional
            Section header in ``config.ini`` that points to the minute-level
            table for the site. The ``table_name`` value of this section is
            used as the site name. Defaults to ``"minute"``.

        Returns
        -------
        str
            The site name (i.e. the ``table_name`` value for the given section).
        """
        # TODO needs an update
        configure = configparser.ConfigParser()
        configure.read(self.config_directory)

        return configure.get(config_key, 'table_name')
    
    def connect_db(self, quiet_connection : bool = False) -> [mysql.connector.MySQLConnection, mysql.connector.cursor.MySQLCursor]:
        """Create a connection to the configured MySQL database.

        Uses the host, user, password, and database name stored in
        ``db_connection_info``. Prints a message and returns ``(None, None)``
        if the connection attempt fails.

        Returns
        -------
        tuple
            A 2-tuple of ``(mysql.connector.MySQLConnection,
            mysql.connector.cursor.MySQLCursor)``. The cursor can be used to
            execute MySQL queries and the connection object can be used to
            commit those changes. Both elements are ``None`` if the connection
            could not be established.
        """

        connection = None
        try:
            connection = mysql.connector.connect(
                host=self.db_connection_info['host'],
                user=self.db_connection_info['user'],
                password=self.db_connection_info['password'],
                database=self.db_connection_info['database']
            )
        except mysql.connector.Error:
            print("Unable to connect to database with given credentials.")
            return None, None
        if not quiet_connection:
            print(f"Successfully connected to database.")
        return connection, connection.cursor()
    
    def connect_siteConfig_db(self, quiet_connection : bool = False) -> (mysql.connector.MySQLConnection, mysql.connector.cursor.MySQLCursor):
        """Create a connection to the ``SiteConfig`` MySQL database.

        Uses the same host, user, and password stored in ``db_connection_info``
        but always connects to the ``SiteConfig`` database regardless of the
        database name in the config file. Prints a message and returns
        ``(None, None)`` if the connection attempt fails.

        Returns
        -------
        tuple
            A 2-tuple of ``(mysql.connector.MySQLConnection,
            mysql.connector.cursor.MySQLCursor)``. The cursor can be used to
            execute MySQL queries and the connection object can be used to
            commit those changes. Both elements are ``None`` if the connection
            could not be established.
        """
        config_db_name = "dev_SiteConfig" if self.use_dev_config_db else "SiteConfig"
        connection = None
        try:
            connection = mysql.connector.connect(
                host=self.db_connection_info['host'],
                user=self.db_connection_info['user'],
                password=self.db_connection_info['password'],
                database=config_db_name
            )
        except mysql.connector.Error:
            print("Unable to connect to database with given credentials.")
            return None, None

        if not quiet_connection:
            print(f"Successfully connected to database.")
        return connection, connection.cursor()

    def get_cached_stat(self, stat_id : str, stat_max_age_hours : int) -> float:
        """Return a cached stat for this site from the SiteConfig ``stat_cache`` table.

        Looks up the most recent row where ``site_name`` matches
        :meth:`get_site_name` and ``stat_id`` matches the given ID.

        Parameters
        ----------
        stat_id : str
            ID of the stat to retrieve (e.g. ``"mean_daily_flow"``).
        stat_max_age_hours : int
            Maximum age in hours of the stat's ``calced_date``, compared against
            the current local time.

        Returns
        -------
        float
            The cached ``stat_value``, or ``None`` if the stat does not exist, is
            older than ``stat_max_age_hours``, or could not be retrieved.
        """
        db_connection, cursor = self.connect_siteConfig_db(quiet_connection=True)
        if db_connection is None:
            return None
        try:
            cursor.execute(
                "SELECT stat_value, calced_date FROM stat_cache WHERE site_name = %s AND stat_id = %s ORDER BY calced_date DESC LIMIT 1",
                (self.get_site_name(), stat_id))
            results = cursor.fetchall()
        except mysql.connector.Error as e:
            print(f"Unable to query stat_cache for {stat_id}: {e}")
            return None
        finally:
            cursor.close()
            db_connection.close()

        if len(results) == 0:
            return None
        stat_value, calced_date = results[0]
        if stat_value is None or calced_date is None:
            return None
        if pd.Timestamp(calced_date) < datetime.now() - timedelta(hours=stat_max_age_hours):
            return None
        return float(stat_value)

    def get_flow_variable_name(self) -> str:
        """Return this site's ``flow_variable_name`` from the SiteConfig ``site`` table.

        Returns
        -------
        str
            The ``flow_variable_name`` for the row where ``site_name`` matches
            :meth:`get_site_name`, or ``None`` if the site has no row, the value
            is NULL, or it could not be retrieved.
        """
        db_connection, cursor = self.connect_siteConfig_db(quiet_connection=True)
        if db_connection is None:
            return None
        try:
            cursor.execute(
                "SELECT flow_variable_name FROM site WHERE site_name = %s LIMIT 1",
                (self.get_site_name(),))
            results = cursor.fetchall()
        except mysql.connector.Error as e:
            print(f"Unable to query flow_variable_name from site table: {e}")
            return None
        finally:
            cursor.close()
            db_connection.close()

        if len(results) == 0 or results[0][0] is None:
            return None
        return results[0][0]

    def get_summary_filtered_events(self) -> pd.DataFrame:
        """Return this site's events from the ``site_events`` table that have
        ``summary_filtered`` set to true.

        Parameters
        ----------
        None

        Returns
        -------
        pd.DataFrame
            DataFrame with columns ``start_time_pt``, ``end_time_pt`` and
            ``event_type``, one row per event. ``end_time_pt`` is ``NaT`` for
            ongoing events. Returns ``None`` if the database connection or the
            query fails (e.g. the ``site_events`` table does not exist).
        """
        db_connection, cursor = self.connect_db(quiet_connection=True)
        if db_connection is None:
            return None
        try:
            cursor.execute(
                "SELECT start_time_pt, end_time_pt, event_type FROM site_events WHERE site_name = %s AND summary_filtered = TRUE",
                (self.get_site_name(),))
            results = cursor.fetchall()
        except mysql.connector.Error as e:
            print(f"Unable to query site_events: {e}")
            return None
        finally:
            cursor.close()
            db_connection.close()

        events = pd.DataFrame(results, columns=['start_time_pt', 'end_time_pt', 'event_type'])
        events['start_time_pt'] = pd.to_datetime(events['start_time_pt'])
        events['end_time_pt'] = pd.to_datetime(events['end_time_pt'])
        return events

    def get_fm_token(self) -> str:
        """Retrieve a Field Manager API token using the configured credentials.

        Sends a GET request to the FieldPop login endpoint with the stored
        ``api_usr`` and ``api_pw`` credentials. Prints a message and returns
        ``None`` if the HTTP request fails or an exception is raised.

        Returns
        -------
        str or None
            The Field Manager API token string on success, or ``None`` if the
            token could not be retrieved.

        Raises
        ------
        Exception
            If ``api_usr`` or ``api_pw`` were not provided in the configuration
            file.
        """
        if self.api_usr is None or self.api_pw is None:
            raise Exception("Cannot retrieve Field Manager API token. Credentials were not provided in configuration file.")
        url = f"https://www.fieldpop.io/rest/login?username={self.api_usr}&password={self.api_pw}"
        try:
            response = requests.get(url)
            # Check if the request was successful (status code 200)
            if response.status_code == 200:
                response = response.json()  # Return the response data as JSON
                return response['data']['token']
            else:
                print(f"Failed to make GET request. Status code: {response.status_code}")
                return None
        except Exception as e:
            print(f"An error occurred: {e}")
            return None
        
    def get_thingsboard_token(self) -> str:
        """Retrieve a ThingsBoard API JWT token using the configured credentials.

        Sends a POST request to the ThingsBoard Cloud login endpoint with the
        stored ``api_usr`` and ``api_pw`` credentials. Prints a message and
        returns ``None`` if the HTTP request fails or an exception is raised.

        Returns
        -------
        str or None
            The ThingsBoard JWT token string on success, or ``None`` if the
            token could not be retrieved.

        Raises
        ------
        Exception
            If ``api_usr`` or ``api_pw`` were not provided in the configuration
            file.
        """
        if self.api_usr is None or self.api_pw is None:
            raise Exception("Cannot retrieve ThingsBoard API token. Credentials were not provided in configuration file.")
        url = 'https://thingsboard.cloud/api/auth/login'

        # Request payload (data to send in the POST)
        payload = {
            'username': self.api_usr,
            'password': self.api_pw
        }

        # Headers
        headers = {
            'Content-Type': 'application/json',
            'Accept': 'application/json'
        }
        try:
            response = requests.post(url, json=payload, headers=headers)
            # Check if the request was successful (status code 200)
            if response.status_code == 200:
                response = response.json()  # Return the response data as JSON
                return response['token']
            else:
                print(f"Failed to make GET request. Status code: {response.status_code}")
                return None
        except Exception as e:
            print(f"An error occurred: {e}")
            return None
        
    def get_fm_device_id(self) -> str:
        """Return the configured API device ID.

        Returns
        -------
        str
            The device ID string from the configuration file.

        Raises
        ------
        Exception
            If ``device_id`` (or ``fieldManager_device_id``) was not provided
            in the configuration file.
        """
        if self.api_device_id is None:
            raise Exception("Field Manager device ID has not been configured.")
        return self.api_device_id
    
    def get_skycentrics_token(self, request_str: str = 'GET /api/devices/ HTTP/1.', date_str: str = None) -> tuple:
        """Generate a Skycentrics HMAC-SHA1 authentication token.

        Constructs a signed token by combining the configured ``api_token``
        and a base64-encoded HMAC-SHA1 signature derived from ``api_secret``,
        the request string, the date string, and an MD5 hash of an empty body.

        Parameters
        ----------
        request_str : str, optional
            The HTTP request line used as part of the signature input
            (e.g. ``'GET /api/devices/ HTTP/1.'``). Defaults to
            ``'GET /api/devices/ HTTP/1.'``.
        date_str : str, optional
            The date string to include in the signature, formatted as
            ``'%a, %d %b %H:%M:%S GMT'``. Defaults to the current UTC time
            formatted in that style.

        Returns
        -------
        tuple
            A 2-tuple of ``(token, date_str)`` where ``token`` is the
            ``"<api_token>:<signature>"`` string and ``date_str`` is the date
            string that was used (either the supplied value or the generated
            one).
        """
        if date_str is None:
            date_str = datetime.utcnow().strftime('%a, %d %b %H:%M:%S GMT')
        signature = base64.b64encode(hmac.new(self.api_secret.encode(),
            '{}\n{}\n{}\n{}'.format(request_str, date_str, '', hashlib.md5(''.encode()).hexdigest()).encode(),
            hashlib.sha1).digest())
        token = '{}:{}'.format(self.api_token, signature.decode())
        return token, date_str
    
    def get_ls_df(self, ls_file_name: str = 'load_shift.csv') -> pd.DataFrame:
        """Load the load-shift schedule CSV and return it as a DataFrame.

        Reads the CSV file from the input directory, parses the ``date`` and
        ``startTime`` columns into a ``startDateTime`` column, and the ``date``
        and ``endTime`` columns into an ``endDateTime`` column. If the file
        does not exist, a warning is printed and an empty DataFrame is returned.

        Parameters
        ----------
        ls_file_name : str, optional
            Name of the load-shift CSV file located in the pipeline's input
            directory. Defaults to ``'load_shift.csv'``.

        Returns
        -------
        pd.DataFrame
            DataFrame containing the load-shift schedule with additional
            ``startDateTime`` and ``endDateTime`` columns, or an empty
            DataFrame if the file does not exist.
        """
        full_ls_filename = f"{self.input_directory}load_shift.csv" 
        if ls_file_name != "" and os.path.exists(full_ls_filename):
            ls_df = pd.read_csv(full_ls_filename)
            ls_df['startDateTime'] = pd.to_datetime(ls_df['date'] + ' ' + ls_df['startTime'])
            ls_df['endDateTime'] = pd.to_datetime(ls_df['date'] + ' ' + ls_df['endTime'])
            return ls_df
        else:
            print(f"The loadshift file '{full_ls_filename}' does not exist. Thus loadshifting will not be added to daily dataframe.")
            return pd.DataFrame()
        
    def get_ls_filename(self, ls_file_name: str = 'load_shift.csv') -> str:
        """Return the full path to the load-shift CSV file if it exists.

        Constructs the full path by joining the input directory with
        ``ls_file_name``. Returns an empty string if the file does not exist
        or if ``ls_file_name`` is an empty string.

        Parameters
        ----------
        ls_file_name : str, optional
            Name of the load-shift CSV file located in the pipeline's input
            directory. Defaults to ``'load_shift.csv'``.

        Returns
        -------
        str
            Full path to the load-shift CSV file, or an empty string if the
            file does not exist.
        """
        full_ls_filename = f"{self.input_directory}{ls_file_name}" 
        if ls_file_name != "" and os.path.exists(full_ls_filename):
            return full_ls_filename
        return ""
    
    def update_ecodash_field_config(self, var_names_df : pd.DataFrame):
        """Upsert this site's sensor display settings into the SiteConfig ``fields`` table.

        Rows of ``var_names_df`` are uploaded when they have a ``variable_name``
        and at least one of ``data_type`` or ``pretty_name``. Each row is
        written with ``INSERT ... ON DUPLICATE KEY UPDATE``, so the ``fields``
        table needs a unique key covering ``(field_name, site_name)``.

        A null or invalid ``color`` (see :meth:`is_valid_color`) is replaced
        with one from :class:`ColorManager` and ``color_schemes.csv``.
        A null ``pretty_name`` is written as the field name. A null ``descr`` is
        written as the pretty name (so the field name if both are null), and
        ``editing_lock`` is set only when ``descr`` is given.

        Optional columns (``descr``, ``secondary_axis``, ``lower_bound``,
        ``upper_bound``, ``graph_id``, ``color``, ``low_alarm``, ``high_alarm``,
        ``fault_time``, ``alarm_codes``, ``summary_group``) are written as NULL
        when absent. ``hourly_shapes_display`` is not written, so values set
        for it in the table are kept.

        After writing, the site's field rows are pulled into the ConfigManager's
        cache with ``get_fields_config_df(hard_db_pull=True)``.

        Parameters
        ----------
        var_names_df : pd.DataFrame
            The Variable_Names.csv DataFrame. Must contain ``variable_alias``,
            ``variable_name``, ``data_type`` and ``pretty_name``.

        Returns
        -------
        None
            Prints a message and returns without writing if required columns
            are missing or the database cannot be reached.
        """
        required_columns = ['variable_alias', 'variable_name', 'data_type', 'pretty_name']
        missing_columns = [col for col in required_columns if col not in var_names_df.columns]
        if len(missing_columns) > 0:
            print(f"Unable to update EcoDash field config. Variable_Names.csv is missing columns: {missing_columns}")
            return

        field_df = var_names_df[
            var_names_df['variable_name'].notna()
            & (var_names_df['data_type'].notna() | var_names_df['pretty_name'].notna())
        ]
        print(field_df)
        if field_df.empty:
            return

        _clean = self._to_db_value

        def _to_bool(value):
            value = _clean(value)
            if value is None or isinstance(value, bool):
                return value
            if isinstance(value, str):
                lowered = value.strip().lower()
                if lowered in ('true', 't', 'yes', 'y', '1'):
                    return True
                if lowered in ('false', 'f', 'no', 'n', '0'):
                    return False
                return None
            return bool(value)

        site_name = self.get_site_name()
        updated_at = datetime.now()
        color_manager = ColorManager(csv_file_path=os.path.join(os.path.dirname(__file__), 'color_schemes.csv'))

        rows = []
        for _, row in field_df.iterrows():
            data_type = _clean(row['data_type'])
            graph_id = _clean(row.get('graph_id'))
            if graph_id == "default":
                graph_id = None
            secondary_axis = _to_bool(row.get('secondary_axis'))

            if graph_id is not None:
                secondary_y = secondary_axis if secondary_axis is not None else True
            else:
                graph_id, secondary_y = self._get_default_graph_assignment(data_type)
            field_name = _clean(row['variable_name'])
            # pretty_name falls back to field_name; description falls back to pretty_name
            pretty_name = _clean(row['pretty_name'])
            if pretty_name is None:
                pretty_name = field_name
            description = _clean(row.get('descr'))
            has_description = description is not None
            if not has_description:
                description = pretty_name
            color = _clean(row.get('color'))
            if color is not None:
                color = str(color).strip()
                if not self.is_valid_color(color):
                    print(f"Invalid color '{color}' for {field_name}; assigning a default color.")
                    color = None
            if color is None:
                color = color_manager.assign_color(field_name)

            rows.append((
                field_name,                     # field_name
                site_name,                      # site_name
                pretty_name,                    # pretty_name
                description,                    # description
                secondary_y,                    # secondary_y
                _clean(row.get('summary_group')), # summary_group
                _clean(row.get('lower_bound')), # lower_bound
                _clean(row.get('upper_bound')), # upper_bound
                graph_id,                       # graph_id
                color,                          # color
                _clean(row.get('low_alarm')),   # low_alarm
                _clean(row.get('high_alarm')),  # high_alarm
                _clean(row.get('fault_time')),  # fault_time
                _clean(row.get('alarm_codes')), # alarm_codes
                _clean(row['variable_alias']),  # field_alias
                data_type,                      # units
                updated_at,                     # updated_at
                "automated",                    # updated_by
                has_description,                # editing_lock (only when descr is given in Variable_Names.csv)
            ))

        columns = ['field_name', 'site_name', 'pretty_name', 'description', 'secondary_y',
                   'summary_group', 'lower_bound', 'upper_bound', 'graph_id', 'color', 'low_alarm', 'high_alarm',
                   'fault_time', 'alarm_codes', 'field_alias', 'units', 'updated_at',
                   'updated_by', 'editing_lock']
        update_clause = ", ".join(f"{col} = VALUES({col})" for col in columns if col not in ('field_name', 'site_name'))
        upsert_query = (
            f"INSERT INTO field ({', '.join(columns)}) "
            f"VALUES ({', '.join(['%s'] * len(columns))}) "
            f"ON DUPLICATE KEY UPDATE {update_clause}"
        )

        db_connection, cursor = self.connect_siteConfig_db(quiet_connection=True)
        if db_connection is None:
            print("Unable to update EcoDash field config: could not connect to SiteConfig database.")
            return
        try:
            for values in rows:
                cursor.execute(upsert_query, values)
            db_connection.commit()
            print(f"Updated {len(rows)} EcoDash field config rows for {site_name}.")
        except mysql.connector.Error as e:
            db_connection.rollback()
            print(f"Unable to update EcoDash field config for {site_name}: {e}")
        finally:
            cursor.close()
            db_connection.close()

        self.get_fields_config_df(hard_db_pull=True)

    # Column in the cached field DataFrame marking rows whose changes are not yet written to the database
    _FIELD_CHANGE_STAGED_COLUMN = "_change_staged"

    def get_fields_config_df(self, hard_db_pull : bool = False) -> pd.DataFrame:
        """Return this site's rows of the SiteConfig ``field`` table.

        Rows come from the ConfigManager's cache when it holds them. Otherwise,
        or when ``hard_db_pull`` is ``True``, they are read from the database
        (``WHERE site_name = get_site_name()``) and cached.

        A hard pull replaces the cache, so changes staged with
        :meth:`update_field_description` that were not yet written with
        :meth:`push_staged_field_changes` are discarded.

        Parameters
        ----------
        hard_db_pull : bool, optional
            If ``True``, always read from the database and refresh the cache.
            Defaults to ``False``.

        Returns
        -------
        pd.DataFrame
            A copy of the cached rows, one per field. Change the cache only
            through ConfigManager methods such as :meth:`update_field_description`.
            Returns ``None`` if the rows could not be read and nothing is cached.
        """
        if hard_db_pull or self._fields_config_df is None:
            site_name = self.get_site_name()
            db_connection, cursor = self.connect_siteConfig_db(quiet_connection=True)
            if db_connection is None:
                print("Unable to pull field config: could not connect to SiteConfig database.")
            else:
                try:
                    cursor.execute("SELECT * FROM field WHERE site_name = %s", (site_name,))
                    results = cursor.fetchall()
                    columns = [col[0] for col in cursor.description]
                    staged_count = self._count_staged_field_changes()
                    if staged_count > 0:
                        print(f"Discarding {staged_count} staged field changes for {site_name} that were not written to the database.")
                    fields_df = pd.DataFrame(results, columns=columns)
                    fields_df[self._FIELD_CHANGE_STAGED_COLUMN] = False
                    self._fields_config_df = fields_df
                except mysql.connector.Error as e:
                    print(f"Unable to pull field config for {site_name}: {e}")
                finally:
                    cursor.close()
                    db_connection.close()

        if self._fields_config_df is None:
            return None
        return self._fields_config_df.drop(columns=[self._FIELD_CHANGE_STAGED_COLUMN]).copy()

    def get_field_pretty_name(self, field_name : str) -> str:
        """Return the ``pretty_name`` of one of this site's fields.

        Reads from the cached rows of :meth:`get_fields_config_df`, pulling them
        from the database only if nothing is cached yet.

        Parameters
        ----------
        field_name : str
            The ``field_name`` of the field (the ``variable_name`` in
            Variable_Names.csv).

        Returns
        -------
        str
            The field's ``pretty_name``, or ``None`` if the field config could
            not be loaded, the field does not exist for this site, or it has no
            ``pretty_name``.
        """
        if self.get_fields_config_df() is None:
            return None
        matches = self._fields_config_df.loc[self._fields_config_df['field_name'] == field_name, 'pretty_name']
        if matches.empty:
            return None
        return self._to_db_value(matches.iloc[0])

    def update_field_description(self, field_name : str, new_desc : str) -> bool:
        """Stage a new description for one of this site's fields.

        Changes the cached row from :meth:`get_fields_config_df` and marks it
        to be written to the database by :meth:`push_staged_field_changes`,
        which :func:`~ecopipeline.load.load.central_load_function` calls.
        ``updated_at`` is set to the current time and ``updated_by`` to
        ``"automated"``. Nothing changes if the cached row's ``editing_lock``
        is set.

        Parameters
        ----------
        field_name : str
            The ``field_name`` of the field to update (the ``variable_name`` in
            Variable_Names.csv).
        new_desc : str
            The new description.

        Returns
        -------
        bool
            ``True`` if the change was staged. ``False`` if the field config
            could not be loaded, the field does not exist for this site, or the
            field is locked.
        """
        if self.get_fields_config_df() is None:
            print(f"Unable to update description for {field_name}: field config could not be loaded.")
            return False

        fields_df = self._fields_config_df
        row_mask = fields_df['field_name'] == field_name
        if not row_mask.any():
            print(f"Unable to update description for {field_name}: field does not exist for {self.get_site_name()}.")
            return False

        editing_lock = self._to_db_value(fields_df.loc[row_mask, 'editing_lock'].iloc[0])
        if editing_lock:
            print(f"Description for {field_name} not updated: field has an editing lock.")
            return False

        fields_df.loc[row_mask, 'description'] = new_desc
        fields_df.loc[row_mask, 'updated_at'] = datetime.now()
        fields_df.loc[row_mask, 'updated_by'] = "automated"
        fields_df.loc[row_mask, self._FIELD_CHANGE_STAGED_COLUMN] = True
        return True

    def push_staged_field_changes(self) -> int:
        """Write field changes staged by :meth:`update_field_description` to the database.

        For each staged row, sets ``description``, ``updated_at`` and
        ``updated_by`` in the SiteConfig ``field`` table. A row whose
        ``editing_lock`` was set in the database after the cache was pulled is
        skipped. Staged flags are cleared once the write is committed.

        Returns
        -------
        int
            The number of rows updated in the database. ``0`` if nothing was
            staged or the write failed; on failure the changes stay staged.
        """
        if self._count_staged_field_changes() == 0:
            return 0

        fields_df = self._fields_config_df
        staged_mask = fields_df[self._FIELD_CHANGE_STAGED_COLUMN]
        site_name = self.get_site_name()
        db_connection, cursor = self.connect_siteConfig_db(quiet_connection=True)
        if db_connection is None:
            print("Unable to write staged field changes: could not connect to SiteConfig database.")
            return 0

        updated_count = 0
        skipped_fields = []
        try:
            for _, row in fields_df[staged_mask].iterrows():
                cursor.execute(
                    "UPDATE field SET description = %s, updated_at = %s, updated_by = %s "
                    "WHERE field_name = %s AND site_name = %s "
                    "AND (editing_lock IS NULL OR editing_lock = FALSE)",
                    (self._to_db_value(row['description']), self._to_db_value(row['updated_at']),
                     self._to_db_value(row['updated_by']), row['field_name'], site_name))
                if cursor.rowcount > 0:
                    updated_count += 1
                else:
                    skipped_fields.append(row['field_name'])
            db_connection.commit()
        except mysql.connector.Error as e:
            db_connection.rollback()
            print(f"Unable to write staged field changes for {site_name}: {e}")
            return 0
        finally:
            cursor.close()
            db_connection.close()

        fields_df[self._FIELD_CHANGE_STAGED_COLUMN] = False
        if len(skipped_fields) > 0:
            print(f"Field changes not written for {site_name} (locked or removed in the database): {skipped_fields}")
        print(f"Wrote {updated_count} staged field changes for {site_name}.")
        return updated_count

    def _count_staged_field_changes(self) -> int:
        if self._fields_config_df is None:
            return 0
        return int(self._fields_config_df[self._FIELD_CHANGE_STAGED_COLUMN].sum())

    @staticmethod
    def _to_db_value(value):
        """Convert NaN/NaT to None and numpy/pandas scalars to python values for mysql-connector."""
        if value is None:
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if isinstance(value, pd.Timestamp):
            return value.to_pydatetime()
        if hasattr(value, 'item'):
            return value.item()
        return value

    # data_type -> (graph_id, secondary_y); unlisted data types fall back to _FALLBACK_GRAPH_ASSIGNMENT
    _DEFAULT_GRAPH_ASSIGNMENTS = {
        'temp': ("tmp_default", False),
        'f': ("tmp_default", False),
        'heat_kw': ("pwr_kw_default", True),
        'kw': ("pwr_kw_default", False),
        'gpm': ("flw_default", False),
        'other': ("cnds_default", True),
        'gallons': ("vlm_default", False),
        'cop': ("cop_default", False),
        'cfm': ("airflw_default", False),
        'cop_instantaneous': ("cop_efc_default", False),
        'efficiency': ("cop_efc_default", True),
        'w': ("pwr_w_default", False),
        'btuhr': ("pwr_w_default", True),
    }
    _FALLBACK_GRAPH_ASSIGNMENT = ("cnds_default", True)

    @staticmethod
    def _get_default_graph_assignment(data_type) -> tuple:
        if data_type is None:
            return (None, None)
        return ConfigManager._DEFAULT_GRAPH_ASSIGNMENTS.get(data_type, ConfigManager._FALLBACK_GRAPH_ASSIGNMENT)
    
    def is_valid_color(self, color : str) -> bool:
        if color in ["aliceblue","antiquewhite","aqua","aquamarine","azure","beige","bisque","black","blanchedalmond","blue","blueviolet",
                        "brown","burlywood","cadetblue","chartreuse","chocolate","coral","cornflowerblue","cornsilk","crimson","cyan","darkblue",
                        "darkcyan","darkgoldenrod","darkgray","darkgrey","darkgreen","darkkhaki","darkmagenta","darkolivegreen","darkorange","darkorchid",
                        "darkred","darksalmon","darkseagreen","darkslateblue","darkslategray","darkslategrey","darkturquoise","darkviolet","deeppink","deepskyblue",
                        "dimgray","dimgrey","dodgerblue","firebrick","floralwhite","forestgreen","fuchsia","gainsboro","ghostwhite","gold","goldenrod","gray","grey",
                        "green","greenyellow","honeydew","hotpink","indianred","indigo","ivory","khaki","lavender","lavenderblush","lawngreen","lemonchiffon",
                        "lightblue","lightcoral","lightcyan","lightgoldenrodyellow","lightgray","lightgrey","lightgreen","lightpink","lightsalmon","lightseagreen",
                        "lightskyblue","lightslategray","lightslategrey","lightsteelblue","lightyellow","lime","limegreen","linen","magenta","maroon","mediumaquamarine",
                        "mediumblue","mediumorchid","mediumpurple","mediumseagreen","mediumslateblue","mediumspringgreen","mediumturquoise","mediumvioletred","midnightblue",
                        "mintcream","mistyrose","moccasin","navajowhite","navy","oldlace","olive","olivedrab","orange","orangered","orchid","palegoldenrod","palegreen",
                        "paleturquoise","palevioletred","papayawhip","peachpuff","peru","pink","plum","powderblue","purple","red","rosybrown","royalblue","saddlebrown",
                        "salmon","sandybrown","seagreen","seashell","sienna","silver","skyblue","slateblue","slategray","slategrey","snow","springgreen","steelblue","tan",
                        "teal","thistle","tomato","turquoise","violet","wheat","white","whitesmoke","yellow","yellowgreen",
                        "#636EFA","#316395","#1F77B4"]:
            return True
        elif re.match(r'^rgb\(\s*\d+\s*,\s*\d+\s*,\s*\d+\s*\)$', color):
            return True
        elif re.match(r'^#[0-9A-Fa-f]{6}$', color):
            return True
        return False
