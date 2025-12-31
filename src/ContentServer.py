
import socket
import threading
import os
import time
import sys
from config import *

class ContentServer:
    def __init__(self,server_id,tcp_port,udp_port,cmd_port,content_dir):
        self.server_id = server_id
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.cmd_port = cmd_port
        self.content_dir = content_dir

        self.active_clients = 0
        self.active_clients_lock = threading.Lock()

        self.files = self.scan_files()
        self.files_lock = threading.Lock()

        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind(('', self.tcp_port))
        self.tcp_socket.listen(10)

        # Command socket for receiving replication commands from Index Server
        self.cmd_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.cmd_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.cmd_socket.bind(('', self.cmd_port))
        self.cmd_socket.listen(5)

        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)  

        print(f"[{self.server_id}] Content Server Started")
        print(f"[{self.server_id}] TCP Port: {tcp_port}")
        print(f"[{self.server_id}] Command Port: {cmd_port}")
        print(f"[{self.server_id}] Content Directory: {content_dir}")
        print(f"[{self.server_id}] Files Available: {list(self.files.keys())}")


    
    def scan_files(self):
        files = {}
        
        if not os.path.exists(self.content_dir):
            os.makedirs(self.content_dir)
            print(f"[{self.server_id}] Created content directory: {self.content_dir}")
            print(f"[{self.server_id}] No files found in content directory.")
            return files
        
        try:
            for filename in os.listdir(self.content_dir):
                filepath = os.path.join(self.content_dir, filename)
                
                if os.path.isfile(filepath):
                    filesize = os.path.getsize(filepath)
                    files[filename] = {"size" : filesize, "path" : filepath}
                    print(f"[{self.server_id}] Found file: {filename} ({filesize} bytes)")
        except Exception as e:
            print(f"[{self.server_id}] Error scanning files: {e}")
        return files    



    def register_with_index(self):
        try:
            print(f"[{self.server_id}] Connecting to Index Server at {INDEX_SERVER_HOST}:{INDEX_SERVER_PORT}")

            # USE TCP, NOT UDP!
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((INDEX_SERVER_HOST, INDEX_SERVER_PORT))

            # Send registration message (add \n at end!)
            register_msg = f"{MSG_REGISTER} {self.server_id} {self.tcp_port} {self.udp_port}\n"
            sock.sendall(register_msg.encode())
            print(f"[{self.server_id}] Sent: {register_msg.strip()}")

            # Receive response (use recv, not recvfrom for TCP!)
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[{self.server_id}] Received: {response}")

            if response != MSG_OK_REGISTERED:
                print(f"[{self.server_id}] Registration failed!")
                sock.close()
                return False

            # Send file list
            print(f"[{self.server_id}] Sending file list...")
            for filename, info in self.files.items():
                # Add \n at end of each message!
                file_msg = f"{MSG_ADD_FILE} {self.server_id} {filename} {info['size']}\n"
                sock.sendall(file_msg.encode())
                print(f"[{self.server_id}] Sent: {file_msg.strip()}")

            # Send DONE_FILES
            done_msg = f"{MSG_DONE_FILES}\n"
            sock.sendall(done_msg.encode())
            print(f"[{self.server_id}] Sent: {MSG_DONE_FILES}")

            # Receive final response
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[{self.server_id}] Received: {response}")

            sock.close()

            if response == MSG_OK_FILES_ADDED:
                print(f"[{self.server_id}] ✓ Registration successful!")
                return True
            else:
                print(f"[{self.server_id}] ✗ Registration failed")
                return False

        except ConnectionRefusedError:
            print(f"[{self.server_id}] ✗ Could not connect to Index Server")
            print(f"[{self.server_id}] Make sure Index Server is running on port {INDEX_SERVER_PORT}")
            return False

        except Exception as e:
            print(f"[{self.server_id}] ✗ Registration error: {e}")
            return False



    def accept_clients(self):
        print(f"[{self.server_id}] Accepting client connections on TCP port {self.tcp_port}...")
        while True:
            try:
                client_socket, addr = self.tcp_socket.accept()

                client_thread = threading.Thread(
                    target=self.handle_client,
                    args=(client_socket, addr),
                    daemon=True
                )
                client_thread.start()

            except KeyboardInterrupt:
                print(f"[{self.server_id}] Shutting down Content Server.")
                self.tcp_socket.close()
                sys.exit(0)
            except Exception as e:
                print(f"[{self.server_id}] Error accepting client: {e}")   

    
    def send_heartbeat(self):
        while True:
            try:
                with self.active_clients_lock:
                    current_load = self.active_clients
                
                message = f"{MSG_HEARTBEAT} {self.server_id} localhost {self.tcp_port} {current_load} {len(self.files)}\n"
                
                self.udp_socket.sendto(message.encode(), (MONITOR_HOST, MONITOR_UDP_PORT))
                
                print(f"[{self.server_id}] Sent heartbeat (load={current_load})")
                
                time.sleep(HEARTBEAT_INTERVAL)
            
            except Exception as e:
                print(f"[{self.server_id}] Heartbeat error: {e}")
                time.sleep(HEARTBEAT_INTERVAL)
    


    def handle_client(self, client_socket, addr):
        try:
            with self.active_clients_lock:
                self.active_clients += 1
            
            print(f"[{self.server_id}] Client connected from {addr} (active: {self.active_clients})")
            
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[{self.server_id}] Request from {addr}: {data}")
            
            parts = data.split()
            if len(parts) != 2 or parts[0] != MSG_GET:
                error_msg = f"{MSG_ERROR_INVALID_REQUEST}\n"
                client_socket.sendall(error_msg.encode())
                print(f"[{self.server_id}] Invalid request format from {addr}")
                return
            
            filename = parts[1]
            
            # Check if file exists locally
            with self.files_lock:
                file_exists_locally = filename in self.files
                if file_exists_locally:
                    file_info = self.files[filename].copy()
            
            if not file_exists_locally:
                # Try to cache from another server
                print(f"[{self.server_id}] File not found locally, attempting to cache: {filename}")
                cached = self.cache_from_peer(filename)
                
                if not cached:
                    error_msg = f"{MSG_ERROR_FILE_NOT_FOUND}\n"
                    client_socket.sendall(error_msg.encode())
                    print(f"[{self.server_id}] File not found anywhere: {filename}")
                    return
                
                # Get the cached file info
                with self.files_lock:
                    file_info = self.files[filename].copy()
                
                print(f"[{self.server_id}] ✓ File cached successfully: {filename}")
            
            response = f"{MSG_OK} {file_info['size']}\n"
            client_socket.sendall(response.encode())
            
            print(f"[{self.server_id}] Sending file: {filename} ({file_info['size']} bytes)")
            
            bytes_sent = 0
            with open(file_info['path'], 'rb') as f:
                while True:
                    chunk = f.read(FILE_CHUNK_SIZE)
                    if not chunk:
                        break
                    client_socket.sendall(chunk)
                    bytes_sent += len(chunk)
            
            print(f"[{self.server_id}] ✓ Transfer complete: {filename} ({bytes_sent} bytes)")
        
        except ConnectionResetError:
            print(f"[{self.server_id}] Client {addr} disconnected abruptly")
        
        except Exception as e:
            print(f"[{self.server_id}] Error handling client {addr}: {e}")
        
        finally:
            # Always decrement counter, even if error occurred
            with self.active_clients_lock:
                self.active_clients -= 1
            
            client_socket.close()
            print(f"[{self.server_id}] Client disconnected from {addr} (active: {self.active_clients})")
    

    
    def run(self):
        if not self.register_with_index():
            print(f"[{self.server_id}] Failed to register with Index Server")
            print(f"[{self.server_id}] Exiting...")
            return
        
        heartbeat_thread = threading.Thread(target=self.send_heartbeat, daemon=True)
        heartbeat_thread.start()
        
        # Start command listener for replication commands
        cmd_thread = threading.Thread(target=self.accept_commands, daemon=True)
        cmd_thread.start()
        
        self.accept_clients()
    
    
    def accept_commands(self):
        """Listen for replication commands from Index Server"""
        print(f"[{self.server_id}] Listening for commands on port {self.cmd_port}...")
        while True:
            try:
                client_socket, addr = self.cmd_socket.accept()
                cmd_thread = threading.Thread(
                    target=self.handle_command,
                    args=(client_socket, addr),
                    daemon=True
                )
                cmd_thread.start()
            except Exception as e:
                print(f"[{self.server_id}] Command listener error: {e}")
    
    
    def handle_command(self, client_socket, addr):
        """Handle incoming command from Index Server"""
        try:
            data = client_socket.recv(BUFFER_SIZE).decode().strip()
            print(f"[{self.server_id}] Received command from {addr}: {data}")
            
            parts = data.split()
            
            if parts[0] == MSG_REPLICATE and len(parts) == 4:
                # REPLICATE filename source_ip source_port
                filename = parts[1]
                source_ip = parts[2]
                source_port = int(parts[3])
                
                success = self.fetch_and_store_file(filename, source_ip, source_port)
                
                if success:
                    response = f"{MSG_REPLICATE_OK} {self.server_id} {filename}\n"
                    client_socket.sendall(response.encode())
                    print(f"[{self.server_id}] ✓ Replication successful: {filename}")
                else:
                    response = f"{MSG_REPLICATE_FAIL} {self.server_id} {filename}\n"
                    client_socket.sendall(response.encode())
                    print(f"[{self.server_id}] ✗ Replication failed: {filename}")
            else:
                response = f"{MSG_ERROR_INVALID_REQUEST}\n"
                client_socket.sendall(response.encode())
        
        except Exception as e:
            print(f"[{self.server_id}] Error handling command: {e}")
        finally:
            client_socket.close()
    
    
    def fetch_and_store_file(self, filename, source_ip, source_port):
        """Fetch file from another Content Server and store locally"""
        try:
            print(f"[{self.server_id}] Fetching {filename} from {source_ip}:{source_port}")
            
            # Connect to source server
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((source_ip, source_port))
            
            # Send GET request
            request = f"{MSG_GET} {filename}\n"
            sock.sendall(request.encode())
            
            # Receive response
            response = sock.recv(BUFFER_SIZE).decode().strip()
            parts = response.split()
            
            if parts[0] != MSG_OK:
                print(f"[{self.server_id}] Source server error: {response}")
                sock.close()
                return False
            
            file_size = int(parts[1])
            print(f"[{self.server_id}] Receiving {filename} ({file_size} bytes)")
            
            # Receive file data
            file_data = b''
            bytes_received = 0
            
            while bytes_received < file_size:
                chunk = sock.recv(min(BUFFER_SIZE, file_size - bytes_received))
                if not chunk:
                    break
                file_data += chunk
                bytes_received += len(chunk)
            
            sock.close()
            
            if bytes_received != file_size:
                print(f"[{self.server_id}] Incomplete transfer: {bytes_received}/{file_size}")
                return False
            
            # Save file to content directory
            filepath = os.path.join(self.content_dir, filename)
            with open(filepath, 'wb') as f:
                f.write(file_data)
            
            # Update local file registry
            with self.files_lock:
                self.files[filename] = {"size": file_size, "path": filepath}
            
            print(f"[{self.server_id}] ✓ Saved {filename} to {filepath}")
            return True
        
        except Exception as e:
            print(f"[{self.server_id}] Error fetching file: {e}")
            return False
    
    
    def cache_from_peer(self, filename):
        """
        Cache a file from another Content Server by querying Index Server.
        Returns True if successful, False otherwise.
        """
        try:
            print(f"[{self.server_id}] Querying Index Server for {filename}...")
            
            # Connect to Index Server
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(10)
            sock.connect((INDEX_SERVER_HOST, INDEX_SERVER_PORT))
            
            # Send HELLO
            sock.sendall(f"{MSG_HELLO}\n".encode())
            
            # Receive WELCOME
            response = sock.recv(BUFFER_SIZE).decode().strip()
            if not response.startswith(MSG_WELCOME):
                print(f"[{self.server_id}] Unexpected response from Index: {response}")
                sock.close()
                return False
            
            # Send GET request
            sock.sendall(f"{MSG_GET} {filename}\n".encode())
            
            # Receive SERVER response
            response = sock.recv(BUFFER_SIZE).decode().strip()
            sock.close()
            
            parts = response.split()
            
            if parts[0] == MSG_ERROR or parts[0] != MSG_SERVER:
                print(f"[{self.server_id}] Index Server: {response}")
                return False
            
            # Parse: SERVER ip port server_id size
            source_ip = parts[1]
            source_port = int(parts[2])
            source_server_id = parts[3]
            
            # Don't fetch from ourselves
            if source_server_id == self.server_id:
                print(f"[{self.server_id}] Cannot cache from self")
                return False
            
            print(f"[{self.server_id}] Caching {filename} from {source_server_id} ({source_ip}:{source_port})")
            
            # Fetch the file
            success = self.fetch_and_store_file(filename, source_ip, source_port)
            
            if success:
                # Notify Index Server about the new file
                self.notify_index_new_file(filename)
            
            return success
        
        except Exception as e:
            print(f"[{self.server_id}] Cache error: {e}")
            return False
    
    
    def notify_index_new_file(self, filename):
        """Notify Index Server that we now have a cached file"""
        try:
            with self.files_lock:
                if filename not in self.files:
                    return
                file_size = self.files[filename]['size']
            
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5)
            sock.connect((INDEX_SERVER_HOST, INDEX_SERVER_PORT))
            
            # Send a special update message
            # We'll reuse REGISTER flow but just for one file
            msg = f"CACHE_UPDATE {self.server_id} {filename} {file_size}\n"
            sock.sendall(msg.encode())
            
            response = sock.recv(BUFFER_SIZE).decode().strip()
            sock.close()
            
            print(f"[{self.server_id}] Notified Index about cached file: {filename} -> {response}")
        
        except Exception as e:
            print(f"[{self.server_id}] Failed to notify Index: {e}")


if __name__ == "__main__":
    # Check command line arguments
    if len(sys.argv) != 2:
        print("Usage: python content_server.py <server_number>")
        print("Example: python content_server.py 1")
        print(f"Available servers: 1-{len(CONTENT_SERVERS)}")
        sys.exit(1)
    
    try:
        server_num = int(sys.argv[1])
    except ValueError:
        print("Error: Server number must be an integer")
        sys.exit(1)
    
    # Validate server number (1-indexed for user, 0-indexed internally)
    if server_num < 1 or server_num > len(CONTENT_SERVERS):
        print(f"Error: Invalid server number. Choose 1-{len(CONTENT_SERVERS)}")
        sys.exit(1)
    
    # Get configuration for this server
    config = CONTENT_SERVERS[server_num - 1]
    
    # Create and run the server
    server = ContentServer(
        server_id=config['server_id'],
        tcp_port=config['tcp_port'],
        udp_port=config['udp_port'],
        cmd_port=config['cmd_port'],
        content_dir=config['content_dir']
    )
    
    try:
        server.run()
    except KeyboardInterrupt:
        print(f"\n[{server.server_id}] Shutting down...")