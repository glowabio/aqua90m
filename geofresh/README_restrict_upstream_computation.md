# Restricting computation for too large upstream catchments

_Written by Merret Buurman, IGB, 2026-11_


## What do we restrict?

To avoid overloading the backend, we can restrict computing and returning certain properties for too large upstream catchments. For example, dissolved polygons are very heavy to compute for many polygons, so it makes sense to restrict this.

> [!NOTE]
> **This does not prevent computing the upstream catchment in the first place.**

The current mechanism does not prevent computing the upstream catchment in the first place, as we do not know beforehand how large an upstream catchment will be. So the procedure is the following:

* Upstream catchment is computed, upstream subc_ids are stored as a list
* If number of subc_ids exceed limit, error is raised
* If not, the required property (e.g. the geometries for all upstream subc_ids, or the dissolved polygon for all upstream subc_ids) is generated and returned.


## Where does this happen (in the code)

The the list of upstream subc_ids is computed using the function `get_upstream_catchment_ids_incl_itself()` (in module `geofresh/upstream_subcids.py`).

When a module calls that function, it should call next the function `too_many_upstream_catchments()` (module `geofresh/restrict_num_subcids.py`), which will raise an error if the number of subc_ids exceeds the limit. The limit is 1000 by default and can be set in the config file (`config.json`, see details below).

Modules that use both of these functions (for example):

* `geofresh/dissolved.py`
* `geofresh/get_polygons.py`
* `geofresh/get_linestrings.py`

> [!WARNING]
> If those modules do not call `too_many_upstream_catchments()`, the computation will not be prevented.

### Usage (how to restrict computation of a property in the code)

The method is defined as:

```
def too_many_upstream_catchments(num_subc_ids, requested_property, specific_limit=None, config_file_path=None):
    ...
```

* `num_subc_ids` is the number of upstream subc_ids that is to be permitted or forbidden (integer).
* `requested_property` is the name of the requested property - just used in the error message for informing the user what was forbidden (string).
* `specific_limit` (optional): If you want to set a lower limit than the overall limit, e.g. for extra-heavy computations (integer).
* `config_file_path` (optional): An alternative path to a `config.json` file, mainly used for testing.

So in another module that computes the upstream subc_ids and then computes some property for them, we would run:

```
    ...

    # Compute the list of upstream subc_ids:
    upstream_subc_ids = upstream_subcids.get_upstream_catchment_ids_incl_itself(conn, subc_id, basin_id, reg_id)

    # Check if number of subc_ids is too big to compute a dissolved polygon(this may raise an error)
    #upstream_subcids.too_many_upstream_catchments(len(upstream_subc_ids), 'dissolved polygon')
    upstream_subcids.too_many_upstream_catchments(len(upstream_subc_ids), 'dissolved polygon', specific_limit=2000)

    # If no error was raised, run the heavy query on the database:
    upstream_ids = ", ".join([str(elem) for elem in subc_ids])
    query = f'''
    SELECT ST_AsText(ST_MemUnion(geom))
    FROM sub_catchments
    WHERE subc_id IN ({upstream_ids})
        AND reg_id = {reg_id}
        AND basin_id = {basin_id}
    '''
    cursor = conn.cursor()
    cursor.execute(query)
    ...
```


## TODO: Improvements to make (in the code)

* Maybe enforce the interruption of computations as soon as too large upstream catchments were computed. However, this would currently also prevents returning the - already computed - upstream catchment ids, so we would throw valuable results to the trash.
* So instead, we could always return the list of upstream subc_ids all the time along with the error message (but this may be too long...).
* At the moment, we hard-code a specific limit for dissolved polygons - that should also be in the config.json maybe...
* Also, we could add a second restriction, by refusing to compute the entire upstream catchment for subc_ids with strahler order xyz or higher.
* Maybe move these functions into their own module, to make it easier to find any modify them.
* Possibly: Add a similar restriction for downstream computations - but those are much less critical, as they only follow one path, so the number of subc_ids is much smaller


## How to set the limit (by configuration)

The **default limit** is 1000 (defined hard-coded in `geofresh/upstream_subcids.py` : `MAX_NUM_UPSTREAM_CATCHMENTS = 1000`).

A different overall limit can be set in **`config.json` file**: `"max_num_upstream_catchments": 3000000`, which is in `/opt/pyg_.../pygeoapi/config.json` (depending on the deployment of course).

Note: Lower limits can be set for specific computations, but currently not by configuration but only by changes in the code.


### Technical details on setting the limit

Pygeoapi looks for the file `config.json` in its working directory (as `./config.json`), or by looking up its path from the environment variable `AQUA90M_CONFIG_FILE`.

The environment variable has to be set so that pygeoapi can read it. You can set it programmatically, by inserting `os.environ['AQUA90M_CONFIG_FILE'] = "/opt/xyz/pygeoapi/config.json"`, or in the linux service file for pygeoapi (e.g. `/etc/systemd/system/pygeoapi.service`):

```
[Service]
...
Environment="AQUA90M_CONFIG_FILE=/opt/pyg_upstream/pygeoapi/config.json"
```

Pygeoapi has to be restarted for changes to take effect.

In addition, every call to `too_many_upstream_catchments()` in a specific module can define a specific limit(which cannot override the overall limit, so it has to be lower to make any difference). This can only be changed in the code, and to take effect, the changes have to be installed.

