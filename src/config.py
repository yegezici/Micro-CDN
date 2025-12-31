
#In this configuration file, we define constants and settings for the Micro-CDN system,
INDEX_SERVER_HOST = 'localhost'
INDEX_SERVER_PORT = 5000

MONITOR_HOST = 'localhost'
MONITOR_UDP_PORT = 6000  # For receiving heartbeats
MONITOR_TCP_PORT = 6001  # For health queries from Index Server
ADMIN_PORT = 6002        # For admin console connections

CONTENT_SERVERS = [
    {
        'server_id': 'CS1',
        'tcp_port': 7001,
        'udp_port': 7002,
        'cmd_port': 7003,           # NEW: Command port for replication
        'content_dir': 'content_server_1'
    },
    {
        'server_id': 'CS2',
        'tcp_port': 7101,
        'udp_port': 7102,
        'cmd_port': 7103,           # NEW: Command port for replication
        'content_dir': 'content_server_2'
    }
]


HEARTBEAT_INTERVAL = 3
HEARTBEAT_TIMEOUT = 8
MONITOR_CHECK_INTERVAL = 2

BUFFER_SIZE = 4096
FILE_CHUNK_SIZE = 4096

# Replication settings
REPLICATION_THRESHOLD = 3          # Replicate after this many requests
REPLICATION_CHECK_INTERVAL = 10    # Check for replication every X seconds



DOWNLOAD_DIR = 'downloads'



MSG_REGISTER = "REGISTER"              # Content Server -> Index Server
MSG_OK_REGISTERED = "OK REGISTERED"    # Index Server -> Content Server
MSG_ADD_FILE = "ADD_FILE"              # Content Server -> Index Server
MSG_DONE_FILES = "DONE_FILES"          # Content Server -> Index Server
MSG_OK_FILES_ADDED = "OK FILES_ADDED" # Index Server -> Content Server



MSG_HELLO = "HELLO"                    # Client -> Index Server
MSG_WELCOME = "WELCOME MICRO-CDN"      # Index Server -> Client
MSG_GET = "GET"                        # Client -> Index/Content Server
MSG_SERVER = "SERVER"                  # Index Server -> Client (response)



MSG_OK = "OK"                          # Content Server -> Client (file found)
MSG_ERROR = "ERROR"                    # Any server -> Any client



MSG_ERROR_FILE_NOT_FOUND = "ERROR FILE_NOT_FOUND"
MSG_ERROR_INVALID_REQUEST = "ERROR INVALID_REQUEST"
MSG_ERROR_UNKNOWN_COMMAND = "ERROR UNKNOWN_COMMAND"



MSG_HEARTBEAT = "HEARTBEAT"            # Content Server -> Monitor (UDP)
MSG_LIST_SERVERS = "LIST_SERVERS"      # Index Server -> Monitor (TCP)
MSG_SERVER_DOWN = "SERVER_DOWN"        # Monitor -> Index Server
MSG_END = "END"                        # Monitor -> Index Server (end of list)

# Replication messages
MSG_REPLICATE = "REPLICATE"            # Index Server -> Content Server
MSG_REPLICATE_OK = "REPLICATE_OK"      # Content Server -> Index Server
MSG_REPLICATE_FAIL = "REPLICATE_FAIL"  # Content Server -> Index Server

STATUS_ALIVE = "alive"
STATUS_DEAD = "dead"

