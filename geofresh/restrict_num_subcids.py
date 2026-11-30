import json
import os
import logging
logging.TRACE = 5
logging.addLevelName(5, "TRACE")
LOGGER = logging.getLogger(__name__)

try:
    # If the package is installed in local python PATH:
    import aqua90m.utils.exceptions as exc
except ModuleNotFoundError as e1:
    try:
        # If we are using this from pygeoapi:
        import pygeoapi.process.aqua90m.utils.exceptions as exc
    except ModuleNotFoundError as e2:
        msg = 'Module not found: '+e1.name+' (imported in '+__name__+').' + \
              ' If this is being run from' + \
              ' command line, the aqua90m directory has to be added to' + \
              ' PATH for python to find it.'
        print(msg)
        LOGGER.debug(msg)


# global variable:
MAX_NUM_UPSTREAM_CATCHMENTS = None
MAX_NUM_POLYGONS_DISSOLVE   = None


def too_many_upstream_catchments(num_subc_ids, requested_property, specific_limit=None, config_file_path=None):
    # To be called by every module handling large upstream catchments, after computing the
    # upstream catchment subc_id, and before computing any property for them.
    max_num = _get_max_upstream_catchments(config_file_path)
    LOGGER.debug(f"Overall max {max_num}")
    if specific_limit is not None:
        if specific_limit < max_num:
            LOGGER.debug(f"Specific limit: {specific_limit} (lower than overall limit {max_num}")
        max_num = min(specific_limit, max_num)
    # This is where we actually check if we exceed the limit:
    if num_subc_ids > max_num:
        err_msg = f"Exceeded limit of catchments ({num_subc_ids}, limit = {max_num}) for which we are allowed to request {requested_property}"
        LOGGER.error(err_msg)
        raise exc.GeoFreshTooManySubcatchments(err_msg)


def too_many_upstream_catchments_dissolve(num_subc_ids, requested_property, specific_limit=None, config_file_path=None):
    # To be called by every module handling large upstream catchments, after computing the
    # upstream catchment subc_id, and before computing any property for them.
    max_num = _get_max_upstream_catchments_dissolve(config_file_path)
    if specific_limit is not None:
        if specific_limit < max_num:
            LOGGER.debug(f"Specific limit: {specific_limit} (lower than overall limit {max_num}")
        max_num = min(specific_limit, max_num)
    # This is where we actually check if we exceed the limit:
    if num_subc_ids > max_num:
        err_msg = f"Exceeded limit of catchments ({num_subc_ids}, limit = {max_num}) for which we are allowed to request {requested_property}"
        LOGGER.error(err_msg)
        raise exc.GeoFreshTooManySubcatchments(err_msg)


#####################
### Local helpers ###
#####################

def _get_from_config_file(property_name, config_file_path=None):
    if config_file_path is None:
        config_file_path = os.environ.get('AQUA90M_CONFIG_FILE', "./config.json")
    try:
        with open(config_file_path, 'r') as config_file:
            config = json.load(config_file)
            #max_num = config["max_num_upstream_catchments"]
            max_num = config[property_name]
            return max_num
    except FileNotFoundError as e:
        LOGGER.info(f"Maximum {property_name} not configured (config file not found).")
    except KeyError as e:
        LOGGER.info(f"Maximum {property_name} not configured (config file does not contain item)")
    return None


def _get_max_upstream_catchments(config_file_path=None):
    # If it was defined already, just return it:
    global MAX_NUM_UPSTREAM_CATCHMENTS
    if MAX_NUM_UPSTREAM_CATCHMENTS is not None:
        return MAX_NUM_UPSTREAM_CATCHMENTS
    # Read value from config file, if available:
    max_num = _get_from_config_file("max_num_upstream_catchments", config_file_path=config_file_path)
    if max_num is not None:
        MAX_NUM_UPSTREAM_CATCHMENTS = max_num
        LOGGER.debug(f"Max number of upstream subc_ids read from config: {MAX_NUM_UPSTREAM_CATCHMENTS}")
    else:
        # Or define hard-coded default as last resort:
        MAX_NUM_UPSTREAM_CATCHMENTS = 5000
        LOGGER.debug(f"Max number of upstream subc_ids read from hard-coded: {MAX_NUM_UPSTREAM_CATCHMENTS}")
    return MAX_NUM_UPSTREAM_CATCHMENTS


def _get_max_upstream_catchments_dissolve(config_file_path=None):
    # If it was defined already, just return it:
    global MAX_NUM_POLYGONS_DISSOLVE
    if MAX_NUM_POLYGONS_DISSOLVE is not None:
        return MAX_NUM_POLYGONS_DISSOLVE
    # Read value from config file, if available:
    max_num = _get_from_config_file("max_num_polygons_dissolve", config_file_path=config_file_path)
    if max_num is not None:
        MAX_NUM_POLYGONS_DISSOLVE = max_num
        LOGGER.debug(f"Max number of polygons for dissolve read from config: {MAX_NUM_POLYGONS_DISSOLVE}")
    else:
        # Or define hard-coded default as last resort:
        MAX_NUM_POLYGONS_DISSOLVE = 1000
        LOGGER.debug(f"Max number of polygons for dissolve read from hard-coded: {MAX_NUM_POLYGONS_DISSOLVE}")
    return MAX_NUM_POLYGONS_DISSOLVE



if __name__ == "__main__":

    # Logging
    verbose = True
    #logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)5s - %(message)s')
    logging.basicConfig(level=logging.DEBUG, format='%(name)s:%(lineno)s - %(levelname)5s - %(message)s')
    logging.getLogger("paramiko").setLevel(logging.WARNING)

    from database_connection import connect_to_db
    from database_connection import get_connection_object

    try:
        # If the package is properly installed, thus it is findable by python on PATH:
        import aqua90m.utils.exceptions as exc
    except ModuleNotFoundError:
        # If we are calling this script from the aqua90m parent directory via
        # "python aqua90m/geofresh/basic_queries.py", we have to make it available on PATH:
        import sys, os
        sys.path.append(os.getcwd())
        import aqua90m.utils.exceptions as exc

    # Get config
    config_file_path = "./config.json"
    with open(config_file_path, 'r') as config_file:
        config = json.load(config_file)
        geofresh_server = config['geofresh_server']
        geofresh_port = config['geofresh_port']
        database_name = config['database_name']
        database_username = config['database_username']
        database_password = config['database_password']
        use_tunnel = config.get('use_tunnel')
        ssh_username = config.get('ssh_username')
        ssh_password = config.get('ssh_password')
        worker_name = config.get('worker_name')
        #localhost = config.get('localhost')

    # Connect to db:
    LOGGER.debug('Connecting to database...')
    conn = get_connection_object(
        geofresh_server, geofresh_port,
        database_name, database_username, database_password, worker_name,
        verbose=verbose, use_tunnel=use_tunnel,
        ssh_username=ssh_username, ssh_password=ssh_password)
    #conn = connect_to_db(geofresh_server, geofresh_port, database_name,
    #database_username, database_password)
    LOGGER.debug('Connecting to database... DONE.')

    ####################
    ### Run function ###
    ####################

    # For how many upstream catchments are we allowed to compute?
    print('\nSTART RUNNING FUNCTION: get_max_upstream_catchments')
    res = _get_max_upstream_catchments(config_file_path = config_file_path)
    print('RESULT:\n%s' % res)

    # For how many upstream catchments are we allowed to compute?
    print('\nSTART RUNNING FUNCTION: get_max_upstream_catchments')
    res = _get_max_upstream_catchments_dissolve(config_file_path = config_file_path)
    print('RESULT:\n%s' % res)

    # Test throwing custom exceptions:
    print('\nTEST CUSTOM EXCEPTION: too_many_upstream_catchments')
    try:
        res = too_many_upstream_catchments(20, 'dummy', specific_limit = 2, config_file_path = None)
        raise RuntimeError('Should not reach here!')
    except exc.GeoFreshTooManySubcatchments as e:
        print('RESULT: Proper exception, saying: %s' % e)

    # Test throwing custom exceptions:
    print('\nTEST CUSTOM EXCEPTION: too_many_upstream_catchments_dissolve')
    try:
        res = too_many_upstream_catchments_dissolve(20, 'dummy', specific_limit = 2, config_file_path = None)
        raise RuntimeError('Should not reach here!')
    except exc.GeoFreshTooManySubcatchments as e:
        print('RESULT: Proper exception, saying: %s' % e)

