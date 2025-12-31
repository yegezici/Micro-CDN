import socket
import threading
import time
from datetime import datetime
from config import *


class IndexServer:
    def __init__(self):
        self.servers = {}
        self.servers_lock = threading.Lock()
        
        self.files = {}
        self.files_lock = threading.Lock()
        
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind((INDEX_SERVER_HOST, INDEX_SERVER_PORT))
        self.tcp_socket.listen(10)
        
        self.monitor_connection = None
        self.monitor_connection_lock = threading.Lock()
        
        # Track pending replications to avoid duplicates
        self.pending_replications = set()
        self.pending_replications_lock = threading.Lock()

        print(f"[Index] Server started on {INDEX_SERVER_HOST}:{INDEX_SERVER_PORT}")
        print(f"[Index] Waiting for content server registrations and client queries...")
    
    
    def print_state(self):
        """
        Print current state of Index Server (for debugging)
        """
        print("\n" + "=" * 60)
        print("INDEX SERVER STATE")
        print("=" * 60)
        
        with self.servers_lock:
            print(f"\nRegistered Servers ({len(self.servers)}):")
            for server_id, info in self.servers.items():
                print(f"  - {server_id}: {info['ip']}:{info['tcp_port']} "
                    f"[{info['status']}] (load: {info['load']})")
        
        with self.files_lock:
            print(f"\nAvailable Files ({len(self.files)}):")
            for filename, info in self.files.items():
                servers_str = ', '.join(info['servers'])
                req_count = info.get('request_count', 0)
                print(f"  - {filename} ({info['size']} bytes) on: [{servers_str}] (requests: {req_count})")
        
        print("=" * 60 + "\n")

    
    def handle_content_server_registration(self, client_socket, addr):
        try:
            print(f"[Index] New connection from {addr}")

            # STEP 1: Receive REGISTER message
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[Index] Received: {data}")

            parts = data.split()

            if len(parts) != 4 or parts[0] != MSG_REGISTER:
                error_msg = f"{MSG_ERROR_INVALID_REQUEST}\n"
                client_socket.sendall(error_msg.encode())
                print(f"[Index] Invalid registration format from {addr}")
                client_socket.close()
                return

            server_id = parts[1]
            tcp_port = int(parts[2])
            udp_port = int(parts[3])

            with self.servers_lock:
                self.servers[server_id] = {
                    'ip': addr[0],
                    'tcp_port': tcp_port,
                    'udp_port': udp_port,
                    'status': STATUS_ALIVE,
                    'load': 0,
                    'last_update': time.time()
                }

            print(f"[Index] ✓ Registered server: {server_id} at {addr[0]}:{tcp_port}")

            response = f"{MSG_OK_REGISTERED}\n"
            client_socket.sendall(response.encode())

            # STEP 2: Receive file list (line by line)
            files_for_this_server = []
            buffer = ""

            while True:
                chunk = client_socket.recv(BUFFER_SIZE).decode()
                if not chunk:
                    break
                
                buffer += chunk

                while '\n' in buffer:
                    line, buffer = buffer.split('\n', 1)
                    line = line.strip()

                    if not line:
                        continue
                    
                    print(f"[Index] Received: {line}")
                    parts = line.split()

                    if parts[0] == MSG_ADD_FILE and len(parts) == 4:
                        filename = parts[2]
                        file_size = int(parts[3])
                        files_for_this_server.append({'name': filename, 'size': file_size})
                        print(f"[Index] Server {server_id} has file: {filename} ({file_size} bytes)")

                    elif parts[0] == MSG_DONE_FILES:
                        print(f"[Index] {server_id} finished sending file list")
                        break
                else:
                    continue
                break
            
            # STEP 3: Update file mappings
            with self.files_lock:
                for file_info in files_for_this_server:
                    filename = file_info['name']

                    if filename not in self.files:
                        self.files[filename] = {'servers': [], 'size': file_info['size'], 'request_count': 0}

                    if server_id not in self.files[filename]['servers']:
                        self.files[filename]['servers'].append(server_id)

            response = f"{MSG_OK_FILES_ADDED}\n"
            client_socket.sendall(response.encode())

            print(f"[Index] ✓ Registration complete for {server_id}")
            print(f"[Index] Total servers: {len(self.servers)}, Total files: {len(self.files)}")

            self.print_state()

        except Exception as e:
            print(f"[Index] Error: {e}")

        finally:
            client_socket.close()
    
    def handle_client_query(self, client_socket, addr):
        try:
            print(f"[Index] Client connected from {addr}")
            
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[Index] Client: {data}")
            
            if data != MSG_HELLO:
                print(f"[Index] Expected HELLO, got: {data}")
            
            welcome_msg = f"{MSG_WELCOME}\n"
            client_socket.sendall(welcome_msg.encode())
            
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[Index] Client request: {data}")
            
            parts = data.split()
            
            if len(parts) != 2 or parts[0] != MSG_GET:
                error_msg = f"{MSG_ERROR_INVALID_REQUEST}\n"
                client_socket.sendall(error_msg.encode())
                client_socket.close()
                return
            
            filename = parts[1]
            print(f"[Index] Looking for file: {filename}")
            
            # ADD THIS: Query Monitor for latest health status
            self.query_monitor_health()
            
            # Rest of the function stays the same...
            with self.files_lock:
                if filename not in self.files:
                    error_msg = f"{MSG_ERROR_FILE_NOT_FOUND}\n"
                    client_socket.sendall(error_msg.encode())
                    print(f"[Index] File not found: {filename}")
                    client_socket.close()
                    return
                
                file_info = self.files[filename]
                available_servers = file_info['servers'].copy()
                file_size = file_info['size']
            
            print(f"[Index] File found on servers: {available_servers}")
            
            with self.servers_lock:
                alive_servers = [
                    sid for sid in available_servers
                    if sid in self.servers and self.servers[sid]['status'] == STATUS_ALIVE
                ]
            
            if not alive_servers:
                error_msg = f"{MSG_ERROR_FILE_NOT_FOUND}\n"
                client_socket.sendall(error_msg.encode())
                print(f"[Index] File exists but all servers are dead")
                client_socket.close()
                return
            
            selected_server_id = self.select_best_server(alive_servers)
            
            with self.servers_lock:
                server_info = self.servers[selected_server_id]
            
            response = f"{MSG_SERVER} {server_info['ip']} {server_info['tcp_port']} {selected_server_id} {file_size}\n"
            client_socket.sendall(response.encode())
            
            # Increment request count for replication tracking
            with self.files_lock:
                if filename in self.files:
                    self.files[filename]['request_count'] = self.files[filename].get('request_count', 0) + 1
                    print(f"[Index] File {filename} request count: {self.files[filename]['request_count']}")
            
            print(f"[Index] ✓ Directed client to {selected_server_id}")
        
        except Exception as e:
            print(f"[Index] Error handling client query: {e}")
        
        finally:
            client_socket.close()
        
        
    def select_best_server(self, server_ids):
        """
        Select the best server from a list of candidates
        
        PURPOSE: Load balancing - choose server with lowest load
        
        WHAT IT DOES:
        1. Looks at load for each server
        2. Returns server_id with minimum load
        3. If tie, returns first one
        
        PARAMETERS:
        - server_ids: List of server IDs that have the file
        
        RETURNS:
        - server_id of best server
        """
        if not server_ids:
            return None
        
        if len(server_ids) == 1:
            return server_ids[0]
        
        # Select server with lowest load
        with self.servers_lock:
            best_server = min(
                server_ids,
                key=lambda sid: self.servers[sid]['load'] if sid in self.servers else float('inf')
            )
        
        return best_server
    
    
    def determine_connection_type(self, client_socket):
        """
        Determine if connection is from Content Server or Client
        
        PURPOSE: Route connection to appropriate handler
        
        WHAT IT DOES:
        1. Peeks at first message (without consuming it)
        2. If starts with "REGISTER" → Content Server
        3. If starts with "HELLO" → Client
        4. Routes to appropriate handler
        
        NOTE: We peek so the handler can still read the full message
        
        PARAMETERS:
        - client_socket: The incoming connection
        
        RETURNS:
        - 'content_server' or 'client' or 'cache_update' or None
        """
        try:
            # Peek at the first message without removing it from buffer
            data = client_socket.recv(BUFFER_SIZE, socket.MSG_PEEK).decode().strip()
            
            if data.startswith(MSG_REGISTER):
                return 'content_server'
            elif data.startswith(MSG_HELLO):
                return 'client'
            elif data.startswith("CACHE_UPDATE"):
                return 'cache_update'
            else:
                return None
        
        except Exception as e:
            print(f"[Index] Error determining connection type: {e}")
            return None
    
    
    def handle_connection(self, client_socket, addr):
        """
        Handle incoming connection (router function)
        
        PURPOSE: Determine connection type and route to appropriate handler
        
        WHAT IT DOES:
        1. Determines if connection is from content server or client
        2. Calls appropriate handler
        
        PARAMETERS:
        - client_socket: The incoming connection
        - addr: Remote address
        """
        connection_type = self.determine_connection_type(client_socket)
        
        if connection_type == 'content_server':
            self.handle_content_server_registration(client_socket, addr)
        elif connection_type == 'client':
            self.handle_client_query(client_socket, addr)
        elif connection_type == 'cache_update':
            self.handle_cache_update(client_socket, addr)
        else:
            print(f"[Index] Unknown connection type from {addr}")
            client_socket.close()
    
    
    def handle_cache_update(self, client_socket, addr):
        """Handle cache update notification from Content Server"""
        try:
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[Index] Cache update from {addr}: {data}")
            
            # CACHE_UPDATE server_id filename size
            parts = data.split()
            
            if len(parts) != 4 or parts[0] != "CACHE_UPDATE":
                client_socket.sendall(f"{MSG_ERROR_INVALID_REQUEST}\n".encode())
                return
            
            server_id = parts[1]
            filename = parts[2]
            file_size = int(parts[3])
            
            # Update file registry
            with self.files_lock:
                if filename in self.files:
                    if server_id not in self.files[filename]['servers']:
                        self.files[filename]['servers'].append(server_id)
                        print(f"[Index] ✓ Added {server_id} to {filename} (cached)")
                else:
                    # File not in registry, add it
                    self.files[filename] = {
                        'servers': [server_id],
                        'size': file_size,
                        'request_count': 0
                    }
                    print(f"[Index] ✓ Added new cached file: {filename} on {server_id}")
            
            client_socket.sendall(f"{MSG_OK}\n".encode())
            self.print_state()
        
        except Exception as e:
            print(f"[Index] Error handling cache update: {e}")
        finally:
            client_socket.close()
    
    
    def accept_connections(self):
        """
        Main loop to accept incoming connections
        
        PURPOSE: Listen for connections from content servers and clients
        
        WHAT IT DOES:
        1. Waits for connection (blocking)
        2. Creates new thread to handle it
        3. Repeats forever
        
        This allows Index Server to handle multiple registrations
        and client queries simultaneously!
        """
        print(f"[Index] Listening for connections...")
        
        while True:
            try:
                client_socket, addr = self.tcp_socket.accept()
                
                # Handle in separate thread
                handler_thread = threading.Thread(
                    target=self.handle_connection,
                    args=(client_socket, addr),
                    daemon=True
                )
                handler_thread.start()
            
            except KeyboardInterrupt:
                print(f"\n[Index] Shutting down...")
                break
            
            except Exception as e:
                print(f"[Index] Error accepting connection: {e}")
    
    
    def run(self):
        monitor_thread = threading.Thread(target=self.connect_to_monitor, daemon=True)
        monitor_thread.start()
        
        # Start replication checker thread
        replication_thread = threading.Thread(target=self.check_replication_loop, daemon=True)
        replication_thread.start()
        
        self.accept_connections()
    
    
    def check_replication_loop(self):
        """Periodically check if any files need replication"""
        while True:
            time.sleep(REPLICATION_CHECK_INTERVAL)
            self.check_and_trigger_replication()
    
    
    def check_and_trigger_replication(self):
        """Check for popular files that need replication"""
        with self.files_lock:
            for filename, info in self.files.items():
                request_count = info.get('request_count', 0)
                current_servers = info['servers']
                
                # Check if file is popular enough for replication
                if request_count >= REPLICATION_THRESHOLD:
                    # Find servers that don't have this file
                    with self.servers_lock:
                        all_alive_servers = [
                            sid for sid, sinfo in self.servers.items()
                            if sinfo['status'] == STATUS_ALIVE
                        ]
                    
                    servers_without_file = [
                        sid for sid in all_alive_servers
                        if sid not in current_servers
                    ]
                    
                    if servers_without_file:
                        # Pick a target server (one without the file)
                        target_server = servers_without_file[0]
                        
                        # Pick a source server (one with the file)
                        source_servers = [
                            sid for sid in current_servers
                            if sid in all_alive_servers
                        ]
                        
                        if source_servers:
                            source_server = source_servers[0]
                            
                            # Check if already pending
                            replication_key = f"{filename}:{target_server}"
                            with self.pending_replications_lock:
                                if replication_key in self.pending_replications:
                                    continue
                                self.pending_replications.add(replication_key)
                            
                            print(f"[Index] 📦 Triggering replication: {filename} -> {target_server}")
                            
                            # Start replication in a new thread
                            threading.Thread(
                                target=self.send_replicate_command,
                                args=(filename, source_server, target_server),
                                daemon=True
                            ).start()
    
    
    def send_replicate_command(self, filename, source_server_id, target_server_id):
        """Send REPLICATE command to target Content Server"""
        try:
            with self.servers_lock:
                source_info = self.servers.get(source_server_id)
                target_info = self.servers.get(target_server_id)
            
            if not source_info or not target_info:
                print(f"[Index] Replication failed: server info not found")
                return
            
            # Find target server's command port from config
            target_cmd_port = None
            for cs in CONTENT_SERVERS:
                if cs['server_id'] == target_server_id:
                    target_cmd_port = cs['cmd_port']
                    break
            
            if not target_cmd_port:
                print(f"[Index] Replication failed: cmd_port not found for {target_server_id}")
                return
            
            # Connect to target server's command port
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(30)  # 30 second timeout
            sock.connect((target_info['ip'], target_cmd_port))
            
            # Send REPLICATE command
            # REPLICATE filename source_ip source_port
            command = f"{MSG_REPLICATE} {filename} {source_info['ip']} {source_info['tcp_port']}\n"
            sock.sendall(command.encode())
            print(f"[Index] Sent: {command.strip()}")
            
            # Wait for response
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[Index] Response: {response}")
            
            sock.close()
            
            # Process response
            parts = response.split()
            if parts[0] == MSG_REPLICATE_OK:
                # Update file registry
                with self.files_lock:
                    if filename in self.files:
                        if target_server_id not in self.files[filename]['servers']:
                            self.files[filename]['servers'].append(target_server_id)
                        # Reset request count after successful replication
                        self.files[filename]['request_count'] = 0
                
                print(f"[Index] ✓ Replication complete: {filename} now on {target_server_id}")
                self.print_state()
            else:
                print(f"[Index] ✗ Replication failed for {filename} to {target_server_id}")
        
        except Exception as e:
            print(f"[Index] Replication error: {e}")
        
        finally:
            # Remove from pending
            replication_key = f"{filename}:{target_server_id}"
            with self.pending_replications_lock:
                self.pending_replications.discard(replication_key)

    def connect_to_monitor(self):
        """Establish persistent connection to Monitor for notifications"""
        while True:
            try:
                print("[Index] Connecting to Monitor...")
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.connect((MONITOR_HOST, MONITOR_TCP_PORT))
                
                with self.monitor_connection_lock:
                    self.monitor_connection = sock
                
                print("[Index] ✓ Connected to Monitor")
                
                # Listen for notifications
                buffer = ""
                while True:
                    chunk = sock.recv(BUFFER_SIZE).decode()
                    if not chunk:
                        break
                    
                    buffer += chunk
                    
                    while '\n' in buffer:
                        line, buffer = buffer.split('\n', 1)
                        line = line.strip()
                        
                        if line.startswith(MSG_SERVER_DOWN):
                            parts = line.split()
                            if len(parts) >= 2:
                                server_id = parts[1]
                                self.mark_server_dead(server_id)
                                print(f"[Index] ⚠️  Received notification: {server_id} is DOWN")
            
            except Exception as e:
                print(f"[Index] Monitor connection error: {e}")
                with self.monitor_connection_lock:
                    self.monitor_connection = None
                time.sleep(5)


    def mark_server_dead(self, server_id):
        """Mark a server as dead"""
        with self.servers_lock:
            if server_id in self.servers:
                self.servers[server_id]['status'] = STATUS_DEAD
                print(f"[Index] Marked {server_id} as DEAD")


    def query_monitor_health(self):
        """Query Monitor for current server health status"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((MONITOR_HOST, MONITOR_TCP_PORT))
            
            sock.sendall(f"{MSG_LIST_SERVERS}\n".encode())
            
            buffer = ""
            while True:
                chunk = sock.recv(BUFFER_SIZE).decode()
                if not chunk:
                    break
                
                buffer += chunk
                
                if MSG_END in buffer:
                    break
            
            sock.close()
            
            # Parse response
            lines = buffer.strip().split('\n')
            for line in lines:
                parts = line.split()
                if parts[0] == MSG_SERVER:
                    server_id = parts[1]
                    load = int(parts[4])
                    status = parts[5]
                    
                    with self.servers_lock:
                        if server_id in self.servers:
                            self.servers[server_id]['load'] = load
                            self.servers[server_id]['status'] = status
            
            return True
        
        except Exception as e:
            print(f"[Index] Failed to query Monitor: {e}")
            return False



# ============================================================================
# MAIN ENTRY POINT
# ============================================================================
if __name__ == "__main__":
    """
    Main program entry point
    
    USAGE:
    python3 index_server.py
    
    No arguments needed - port is configured in config.py
    """
    print("=" * 60)
    print("MICRO-CDN INDEX SERVER")
    print("=" * 60)
    print()
    
    server = IndexServer()
    
    try:
        server.run()
    except KeyboardInterrupt:
        print("\n[Index] Shutting down...")