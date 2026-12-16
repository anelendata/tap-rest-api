import attr, backoff, dateutil, datetime, hashlib, os, requests
import simplejson as json
from urllib.parse import quote as urlquote
from requests.auth import HTTPBasicAuth, HTTPDigestAuth
from dateutil.tz import tzoffset

import jinja2
import jsonpath_ng as jsonpath

import singer
from singer import utils
import singer.metrics as metrics


USER_AGENT = ("Mozilla/5.0 (Macintosh; scitylana.singer.io) " +
              "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/50.0.2661.102 " +
              "Safari/537.36 ")
LOGGER = singer.get_logger()


# StitchData compatible timestamp meta data
#  https://www.stitchdata.com/docs/data-structure/system-tables-and-columns
# The timestamp of the record extracted from the source
EXTRACT_TIMESTAMP = "_sdc_extracted_at"
# The timestamp of the record submit to the destination
# (kept null at extraction)
BATCH_TIMESTAMP = "_sdc_batched_at"


@attr.s
class Stream(object):
    tap_stream_id = attr.ib()
    kwargs = attr.ib()


def get_streams(config):
    if config.get("streams"):
        stream_names = config["streams"].split(",")
    elif config.get("schema"):
        stream_names = [config["schema"]]
    else:
        raise Exception("Config needs to specify streams or schema variable.")

    streams = dict()
    for stream in stream_names:
        stream = stream.strip()
        streams[stream] = Stream(stream, config)

    return streams


def get_abs_path(path):
    """Returns the absolute path"""
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)


def parse_datetime_tz(datetime_str, default_tz_offset=0):
    d = dateutil.parser.parse(datetime_str)
    if not d.tzinfo:
        d = d.replace(tzinfo=tzoffset(None, default_tz_offset))
    return d


def human_readable(bookmark_type, t):
    readable = t
    if t is not None and bookmark_type == "timestamp":
        try:
            ds = datetime.datetime.fromtimestamp(t)
        except:
            raise Exception("bookmark type is set to timestamp, but the value {t} isn't timestamp")
        readable = f"{str(t)} ({str(ds)})"
    return readable


def _get_jsonpath(raw, path):
    jsonpath_expr = jsonpath.parse(path)
    record = [match.value for match in jsonpath_expr.find(raw)]
    return record


def get_record(raw_item, record_level):
    """
    Dig the items until the target schema
    """
    if not record_level:
        return raw_item

    record = _get_jsonpath(raw_item, record_level)
    if len(record) != 1:
        raise Exception(f"jsonpath match records: {len(record)}, expected 1.")

    return record[0]


def get_record_list(raw_data, record_list_level):
    """
    Dig the raw data to the level that contains the list of the records
    """
    if not record_list_level:
        return raw_data
    data = _get_jsonpath(raw_data, record_list_level)
    return data


def unnest(data, json_path, target_col_name):
    obj = _get_jsonpath(data, json_path)
    if (obj):
        data[target_col_name] = obj[0]
    return data


def get_bookmark_type_and_key(config, stream):
    """
    If config value timestamp_key, datetime_key, or index_key is a dictionary
    and has value for the stream, it will be prioritized.
    Otherwise, timestamp_key > datetime_key > index_key
    """
    bm_type = None
    bm_key = None
    ts_key = config.get("timestamp_key")
    dt_key = config.get("datetime_key")
    i_key = config.get("index_key")
    ts_keys = config.get("timestamp_keys")
    dt_keys = config.get("datetime_keys")
    i_keys = config.get("index_keys")

    assert dt_key is None or isinstance(dt_key, str), "config.datetime_key must be a string"
    assert ts_key is None or isinstance(ts_key, str), "config.timestamp_key must be a string"
    assert i_key is None or isinstance(i_key, str), "config.index_key must be a string"

    if isinstance(ts_keys, dict) and ts_keys.get(stream):
        return "timestamp", ts_keys.get(stream)
    if isinstance(dt_keys, dict) and dt_keys.get(stream):
        return "datetime", dt_keys.get(stream)
    if isinstance(i_keys, dict) and i_keys.get(stream):
        return "index", i_keys.get(stream)

    if ts_key:
        return "timestamp", ts_key
    if dt_key:
        return "datetime", dt_key
    if i_key:
        return "index", i_key

    raise KeyError("You need to set timestamp_key, datetime_key, or index_key")


def get_streams_to_sync(streams, state):
    '''Get the streams to sync'''
    current_stream = singer.get_currently_syncing(state)
    result = dict(streams)

    if current_stream:
        for key in streams.keys():
            if result[key].tap_stream_id != current_stream:
                result.pop(key, None)

    if not result:
        raise Exception("Unknown stream {} in state".format(current_stream))

    return result


def get_selected_streams(remaining_streams, annotated_schema):
    selected_streams = []

    for key in remaining_streams.keys():
        stream = remaining_streams[key]
        tap_stream_id = stream.tap_stream_id
        for stream_idx, annotated_stream in enumerate(
                annotated_schema.streams):
            if tap_stream_id == annotated_stream.tap_stream_id:
                schema = annotated_stream.schema
                if (hasattr(schema, "selected")) and (schema.selected is True):
                    selected_streams.append(stream)

    return selected_streams

def format_datetime(
        config: dict,
        dt: datetime.datetime,
        ):
    if config.get("url_param_datetime_format"):
        dt_str = dt.strftime(config["url_param_datetime_format"])
    else:
        sep = config.get("url_param_isoformat_sep", "T")
        timespec = config.get("url_param_isoformat_timespec", "auto")
        dt_str = dt.isoformat(sep, timespec)
    if config.get("url_param_isoformat_use_zulu"):
        dt_str = dt_str.replace("+00:00", "Z")
    return dt_str

def get_start(config, state, tap_stream_id, bookmark_key):
    """
    state file, given by --state <state_file> prioritizes over the start
    value given by config or args

    For human convenience, start_datetime (more human readable) is also looked
    up when timestamp_key is set but start_timestamp is not set.
    """
    current_bookmark = singer.get_bookmark(state, tap_stream_id, bookmark_key)
    bookmark_type, _ = get_bookmark_type_and_key(config, tap_stream_id)
    if current_bookmark is None:
        if bookmark_type == "timestamp":
            if (not config.get("start_timestamp") and
                    not config.get("start_datetime")):
                raise KeyError("timestamp_key is set but neither " +
                               "start_timestamp or start_datetime is set")
            current_bookmark = config.get("start_timestamp")
            if current_bookmark is None:
                current_bookmark = dateutil.parser.parse(
                    config["start_datetime"]).timestamp()
            else:
                current_bookmark = get_float_timestamp(current_bookmark)
        elif bookmark_type == "datetime":
            if not config.get("start_datetime"):
                raise KeyError(
                    "datetime_key is set but start_datetime is not set")
            current_bookmark = config.get("start_datetime")
        elif bookmark_type == "index":
            if config.get("start_index") is None:
                raise KeyError("index_key is set but start_index is not set")
            current_bookmark = config.get("start_index")

    return current_bookmark


def get_end(config, tap_stream_id):
    """
    For human convenience, end_datetime (more human readable) is also looked
    up when timestamp_key is set but end_timestamp is not set.
    """
    bookmark_type, _ = get_bookmark_type_and_key(config, tap_stream_id)
    if bookmark_type == "timestamp":
        end_from_config = config.get("end_timestamp")
        if end_from_config is None:
            if config.get("end_datetime") is not None:
                end_from_config = dateutil.parser.parse(
                    config["end_datetime"]).timestamp()
            else:
                # Bookmarks/records are UTC; use an explicit UTC "now" so the end
                # bound does not skew on a non-UTC host.
                end_from_config = datetime.datetime.now(
                    datetime.timezone.utc).timestamp()
    elif bookmark_type == "datetime":
        end_from_config = config.get("end_datetime")
        if not end_from_config:
            # utcnow(), not now(): the datetime bookmark and the records it is
            # compared against are UTC. Local now() would offset the upper bound
            # by the host's timezone (e.g. gate out the last N hours of data).
            end_from_config = format_datetime(config, datetime.datetime.utcnow())
    elif bookmark_type == "index":
        end_from_config = config.get("end_index")
    return end_from_config


def get_digest_from_record(record):
    digest = hashlib.md5(
        json.dumps(record, sort_keys=True).encode("utf-8")
    ).hexdigest()
    return digest


def get_float_timestamp(ts):
    # Handle the data with sub-seconds converted to int
    ex_digits = len(str(int(ts))) - 10
    value = float(ts) / (pow(10, ex_digits))
    return value


def same_bookmark(bookmark_type, a, b):
    """True if bookmark values a and b are the same point (datetimes compared as
    instants, so the format and the time zone offset don't matter)."""
    if a is None or b is None:
        return a is None and b is None
    if bookmark_type == "datetime":
        return parse_datetime_tz(a) == parse_datetime_tz(b)
    if bookmark_type == "timestamp":
        return get_float_timestamp(a) == get_float_timestamp(b)
    return str(a) == str(b)


def get_last_update(config, tap_stream_id, record, current):
    last_update = current
    bookmark_type, bookmark_key = get_bookmark_type_and_key(config, tap_stream_id)
    if bookmark_type == "timestamp":
        value = _get_jsonpath(record, bookmark_key)[0]
        if value:
            value = get_float_timestamp(value)
            if value > current:
                last_update = value
        else:
            KeyError("timestamp_key not found in the record")
    elif bookmark_type == "datetime":
        try:
            value = _get_jsonpath(record, bookmark_key)[0]
        except Exception as e:
            raise KeyError(f"datetime_key {bookmark_key} not found in the record: {record}")

        record_datetime = parse_datetime_tz(value)
        current_datetime = parse_datetime_tz(current)

        if record_datetime > current_datetime:
            last_update = format_datetime(config, record_datetime)
        else:
            last_update = format_datetime(config, current_datetime)
    elif bookmark_type == "index":
        current_index = str(_get_jsonpath(record, bookmark_key)[0])
        LOGGER.debug("Last update will be updated from %s to %s" %
                     (last_update, current_index))
        # When index is an integer, it's dangerous to compare 9 and 10 as
        # string for example.
        try:
            current_index = int(current_index)
        except ValueError:
            if type(last_update) == int:
                # When the index suddenly changes to str, fall back to string
                LOGGER.warning(
                    "Previously index was throught to be integer. Now" +
                    " it seems to be string type. %s %s" %
                    (last_update, current_index))
            last_update = str(last_update)
        if current_index and (not current or current_index > current):
            last_update = current_index
        else:
            KeyError("index_key not found in the record")
    else:
        raise KeyError(
            "Neither timestamp_key, datetime_key, or index_key is set")
    return last_update


def get_init_endpoint_params(config, state, tap_stream_id):
    bookmark_type, bookmark_key = get_bookmark_type_and_key(config, tap_stream_id)
    params = dict(config)
    start = get_start(config, state, tap_stream_id, "last_update")
    end = get_end(config, tap_stream_id)
    if bookmark_type == "timestamp":
        start_datetime = format_datetime(config, datetime.datetime.fromtimestamp(start))
        end_datetime = format_datetime(config, datetime.datetime.fromtimestamp(end))
        params.update({
            "start_timestamp": start,
            "end_timestamp": end,
            "start_datetime": start_datetime,
            "end_datetime": end_datetime,
            "start_date": start_datetime[0:10],
            "end_date": end_datetime[0:10],
            "timestamp_key": bookmark_key,
        })
    elif bookmark_type == "datetime":
        params.update({
            "start_timestamp": dateutil.parser.parse(start).timestamp(),
            "end_timestamp": dateutil.parser.parse(end).timestamp(),
            "start_datetime": start,
            "end_datetime": end,
            "start_date": start[0:10],
            "end_date": end[0:10],
            "datetime_key": bookmark_key,
        })
    elif bookmark_type == "index":
        start_datetime = config.get("start_datetime")
        start_date = start_datetime[0:10] if start_datetime else None
        end_datetime = config.get("end_datetime")
        if not end_datetime:
            end_datetime = format_datetime(config, datetime.datetime.utcnow())
        end_date = end_datetime[0:10] if end_datetime else None
        params.update({
            "start_datetime": start_datetime,
            "end_datetime": end_datetime,
            "start_date": start_date,
            "end_date": end_date,
            "start_index": start,
            "end_index": end,
            "index_key": bookmark_key,
        })

    params.update(
        {
            "stream": tap_stream_id,
            "current_page": config.get("page_start", 0),
            "current_offset": config.get("offset_start", 0),
            "last_update": start,
         }
    )

    return params


def iter_window_bounds(start_epoch, end_epoch, window_seconds):
    """Yield contiguous, half-open [w_start, w_end) windows (in epoch seconds)
    covering [start_epoch, end_epoch].

    Windows are contiguous (each w_end is the next w_start) and the final window's
    end is clamped to end_epoch, so the union is exactly [start_epoch, end_epoch]
    with no gaps and no overlaps. Yields nothing when start_epoch >= end_epoch.
    """
    if not window_seconds or window_seconds <= 0:
        raise ValueError("window_size must be a positive number of seconds")
    w_start = float(start_epoch)
    end_epoch = float(end_epoch)
    while w_start < end_epoch:
        w_end = min(w_start + window_seconds, end_epoch)
        yield w_start, w_end
        w_start = w_end


def get_windowed_endpoint_params(config, tap_stream_id, w_start_epoch, w_end_epoch):
    """Like get_init_endpoint_params, but for a single [w_start, w_end) window given
    as epoch seconds. Windowing requires a time-ordered bookmark, so only datetime
    and timestamp bookmark types are supported.
    """
    bookmark_type, bookmark_key = get_bookmark_type_and_key(config, tap_stream_id)
    params = dict(config)
    # utcfromtimestamp (not fromtimestamp): the window epochs are UTC, and the
    # formatted bounds go into the URL filter and the per-record write-gate, both
    # of which compare against UTC record timestamps. Local conversion would skew
    # both on a non-UTC host.
    start_datetime = format_datetime(config, datetime.datetime.utcfromtimestamp(w_start_epoch))
    end_datetime = format_datetime(config, datetime.datetime.utcfromtimestamp(w_end_epoch))
    params.update({
        "start_timestamp": w_start_epoch,
        "end_timestamp": w_end_epoch,
        "start_datetime": start_datetime,
        "end_datetime": end_datetime,
        "start_date": start_datetime[0:10],
        "end_date": end_datetime[0:10],
    })
    if bookmark_type == "timestamp":
        params["timestamp_key"] = bookmark_key
    elif bookmark_type == "datetime":
        params["datetime_key"] = bookmark_key
    else:
        raise ValueError("window_size requires a datetime or timestamp bookmark")

    params.update({
        "stream": tap_stream_id,
        "current_page": config.get("page_start", 0),
        "current_offset": config.get("offset_start", 0),
        "last_update": w_start_epoch if bookmark_type == "timestamp" else start_datetime,
    })
    return params


def get_window_seconds(config, tap_stream_id):
    """Resolve the replication window size (in seconds) for a stream, or None.

    This mirrors the multi-stream bookmark-key convention (see ``datetime_keys``):
    a per-stream dict overrides the single default value. Precedence, highest first:

      1. ``window_sizes[stream]`` -- per-stream override, in HOURS. A value of 0 or
         null explicitly disables windowing for that stream (even if a default is set).
      2. ``window_size_seconds``  -- default, in seconds.
      3. ``window_size_hours``    -- default, in hours.

    Returns None when no window applies, in which case the tap issues a single
    open-ended request (the original behavior). Letting ``window_sizes`` name only
    the streams that need it is how a multi-stream tap windows, say, transactions
    without windowing every other datetime stream.
    """
    per_stream = config.get("window_sizes")
    if isinstance(per_stream, dict) and tap_stream_id in per_stream:
        v = per_stream[tap_stream_id]
        return float(v) * 3600.0 if v else None
    secs = config.get("window_size_seconds")
    if secs:
        return float(secs)
    hours = config.get("window_size_hours")
    if hours:
        return float(hours) * 3600.0
    return None


def get_http_headers(config=None):
    if not config or not config.get("http_headers"):
        return {"User-Agent": USER_AGENT,
                "Content-type": "application/json"}

    headers = config["http_headers"]
    if type(headers) == str:
        headers = json.loads(headers)
    LOGGER.debug(headers)
    return headers


def get_endpoint(url_format, tap_stream_id, data):
    """ Get the full url for the endpoint including query

    In addition to data passed from config values, it will create "resource"
    that is derived from tap_stream_id.

    The special characters in query are quoted with "%XX"

    URL can be something like:
        https://api.example.com/1/{resource}? \
          last_update_start={start_datetime}&last_update_end={end_datetime}& \
          items_per_page={items_per_page}&page={current_page}
    """
    params = dict()
    for key in data:
        params[key] = urlquote(str(data[key]).encode("utf-8"))
    params["resource"] = urlquote(str(tap_stream_id).encode("utf-8"))
    return url_format.format(**params)


def get_next_page_token_level(config, tap_stream_id):
    """The jsonpath to the continuation token in the raw response, or None.

    ``next_page_token_level`` is a jsonpath string, or a dictionary of stream ID ->
    jsonpath (same convention as ``record_list_level``). Token pagination is enabled
    for a stream only when this resolves to a value.
    """
    level = config.get("next_page_token_level")
    if isinstance(level, dict):
        level = level.get(tap_stream_id)
    return level or None


def get_next_page_token(config, tap_stream_id, raw_data):
    """Extract the continuation token from the raw (un-leveled) response.

    Returns None when the token is missing, null or empty, which ends paging.
    """
    level = get_next_page_token_level(config, tap_stream_id)
    if not level or not isinstance(raw_data, (dict, list)):
        return None
    found = _get_jsonpath(raw_data, level)
    if not found or found[0] in (None, ""):
        return None
    return found[0]


def get_next_page_endpoint(config, tap_stream_id, data, endpoint, next_page_token):
    """Render the URL of the next page from the ``next_page_url`` Jinja2 template.

    ``next_page_urls`` (stream ID -> template) overrides ``next_page_url`` per stream,
    same as ``urls`` over ``url``. The template gets every value ``get_endpoint``
    gets (URL-quoted the same way), plus:

    - ``endpoint``: the URL of the first page (``url`` rendered for this query)
    - ``next_page_token``: the token from the previous response, URL-quoted
      (``/``, ``+`` and ``=`` included)

    Example: ``"{{ endpoint }}&nextPageToken={{ next_page_token }}"``
    """
    template = (config.get("next_page_urls") or {}).get(
        tap_stream_id, config.get("next_page_url"))
    if not template:
        raise ValueError(
            f"{tap_stream_id}: next_page_token_level is set but next_page_url is not")
    params = dict()
    for key in data:
        params[key] = urlquote(str(data[key]).encode("utf-8"))
    params["resource"] = urlquote(str(tap_stream_id).encode("utf-8"))
    params["endpoint"] = endpoint
    params["next_page_token"] = urlquote(str(next_page_token).encode("utf-8"), safe="")
    return jinja2.Template(template, undefined=jinja2.StrictUndefined).render(**params)


def _giveup(exc):
    return exc.response is not None \
        and 400 <= exc.response.status_code < 500 \
        and exc.response.status_code != 429


@utils.backoff((requests.exceptions.RequestException,), _giveup)
@utils.ratelimit(20, 1)
def generate_request(stream_id, url, auth_method="no_auth", headers=None,
                     username=None, password=None):
    """
    url: URL with pre-encoded query. See get_endpoint()
    """
    if not auth_method or auth_method == "no_auth":
        auth = None
    elif auth_method == "basic":
        auth = HTTPBasicAuth(username, password)
    elif auth_method == "digest":
        auth = HTTPDigestAuth(username, password)
    else:
        raise ValueError("Unknown auth method: " + auth_method)

    LOGGER.info("Using %s authentication method." % auth_method)

    headers = headers or get_http_headers()

    with metrics.http_request_timer(stream_id) as timer:
        resp = requests.get(url,
                            headers=headers,
                            auth=auth)
        timer.tags[metrics.Tag.http_status_code] = resp.status_code
        resp.raise_for_status()
        return resp.json()
