import socket
import sys
import os
from config import *


class CDNClient:
    def __init__(self):
        if not os.path.exists(DOWNLOAD_DIR):
            os.makedirs(DOWNLOAD_DIR)
            print(f"[Client] Created download directory: {DOWNLOAD_DIR}")
    
    
    def download_from_content_server(self, server_ip, server_port, filename):
        try:
            print(f"[Client] Connecting to Content Server at {server_ip}:{server_port}")
            
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((server_ip, server_port))
            print(f"[Client] Connected successfully")
            
            # Send GET request
            request = f"{MSG_GET} {filename}\n"
            sock.sendall(request.encode())
            print(f"[Client] Sent: {request.strip()}")
            
            # Receive response (first line: "OK size" or "ERROR ...")
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[Client] Received: {response}")
            
            # Parse response
            parts = response.split()
            
            if len(parts) < 2:
                print(f"[Client] ✗ Invalid response from server")
                sock.close()
                return False
            
            # Check if response is OK or ERROR
            if parts[0] == MSG_OK:
                # File found! Download it
                file_size = int(parts[1])
                print(f"[Client] File size: {file_size} bytes")
                print(f"[Client] Downloading...")
                
                # Receive file data
                file_data = b''  # bytes object
                bytes_received = 0
                
                while bytes_received < file_size:
                    # Receive chunk (up to BUFFER_SIZE bytes)
                    chunk = sock.recv(min(BUFFER_SIZE, file_size - bytes_received))
                    
                    if not chunk:
                        # Connection closed prematurely
                        print(f"[Client] ✗ Connection closed before receiving all data")
                        sock.close()
                        return False
                    
                    file_data += chunk
                    bytes_received += len(chunk)
                    
                    # Show progress
                    progress = (bytes_received / file_size) * 100
                    print(f"[Client] Progress: {bytes_received}/{file_size} bytes ({progress:.1f}%)")
                
                # Save file to download directory
                save_path = os.path.join(DOWNLOAD_DIR, filename)
                with open(save_path, 'wb') as f:
                    f.write(file_data)
                
                print(f"[Client] ✓ Download complete!")
                print(f"[Client] File saved to: {save_path}")
                sock.close()
                return True
            
            elif parts[0] == MSG_ERROR:
                # Error occurred
                error_type = ' '.join(parts[1:])
                print(f"[Client] ✗ Error: {error_type}")
                sock.close()
                return False
            
            else:
                print(f"[Client] ✗ Unknown response from server")
                sock.close()
                return False
        
        except ConnectionRefusedError:
            print(f"[Client] ✗ Could not connect to server at {server_ip}:{server_port}")
            print(f"[Client] Make sure Content Server is running")
            return False
        
        except Exception as e:
            print(f"[Client] ✗ Error: {e}")
            return False
    
    
    def request_file_location_from_index(self, filename):
        """
        Ask Index Server where to find a file
        
        PURPOSE: Query Index Server to locate which Content Server has the file
        
        WHAT IT DOES:
        1. Connects to Index Server
        2. Sends "HELLO" greeting
        3. Sends "GET filename" request
        4. Receives "SERVER ip port server_id size" response
        5. Returns server information
        
        PROTOCOL:
        Client -> Index: "HELLO"
        Index -> Client: "WELCOME MICRO-CDN"
        Client -> Index: "GET filename"
        Index -> Client: "SERVER localhost 7001 CS1 1024"
                    OR: "ERROR FILE_NOT_FOUND"
        
        NOTE: This function is NOT USED YET in Phase 3
        We'll use it in Phase 4 when Index Server is ready!
        
        PARAMETERS:
        - filename: Name of file to locate
        
        RETURNS:
        Dictionary with server info:
        {
            'ip': 'localhost',
            'port': 7001,
            'server_id': 'CS1',
            'size': 1024
        }
        OR None if error
        """
        try:
            print(f"[Client] Connecting to Index Server at {INDEX_SERVER_HOST}:{INDEX_SERVER_PORT}")
            
            # Create TCP socket
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((INDEX_SERVER_HOST, INDEX_SERVER_PORT))
            print(f"[Client] Connected to Index Server")
            
            # Send HELLO
            hello_msg = f"{MSG_HELLO}\n"
            sock.sendall(hello_msg.encode())
            
            # Receive WELCOME
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[Client] Index Server: {response}")
            
            if response != MSG_WELCOME:
                print(f"[Client] ✗ Unexpected greeting from Index Server")
                sock.close()
                return None
            
            # Send GET request
            get_msg = f"{MSG_GET} {filename}\n"
            sock.sendall(get_msg.encode())
            print(f"[Client] Sent: {get_msg.strip()}")
            
            # Receive response
            response = sock.recv(BUFFER_SIZE).decode().strip()
            print(f"[Client] Received: {response}")
            
            sock.close()
            
            # Parse response
            parts = response.split()
            
            if len(parts) < 2:
                print(f"[Client] ✗ Invalid response from Index Server")
                return None
            
            if parts[0] == MSG_SERVER:
                # Format: SERVER <ip> <port> <server_id> <size>
                if len(parts) != 5:
                    print(f"[Client] ✗ Invalid SERVER response format")
                    return None
                
                server_info = {
                    'ip': parts[1],
                    'port': int(parts[2]),
                    'server_id': parts[3],
                    'size': int(parts[4])
                }
                
                print(f"[Client] File found on server: {server_info['server_id']}")
                return server_info
            
            elif parts[0] == MSG_ERROR:
                error_type = ' '.join(parts[1:])
                print(f"[Client] ✗ Error from Index Server: {error_type}")
                return None
            
            else:
                print(f"[Client] ✗ Unknown response from Index Server")
                return None
        
        except ConnectionRefusedError:
            print(f"[Client] ✗ Could not connect to Index Server")
            print(f"[Client] Make sure Index Server is running on port {INDEX_SERVER_PORT}")
            return None
        
        except Exception as e:
            print(f"[Client] ✗ Error querying Index Server: {e}")
            return None
    
    
    def download_file(self, filename, use_index=True):
        """
        Download a file from the CDN
        
        PURPOSE: Main entry point for downloading files
        
        WHAT IT DOES:
        - If use_index=False (Phase 3): Directly connect to first content server
        - If use_index=True (Phase 4): Ask Index Server, then download
        
        PARAMETERS:
        - filename: Name of file to download
        - use_index: Whether to use Index Server (default: False for Phase 3)
        
        RETURNS:
        - True if successful
        - False if failed
        """
        if use_index:
            # Phase 4: Use Index Server to find file
            print(f"[Client] Looking up file location from Index Server...")
            
            server_info = self.request_file_location_from_index(filename)
            
            if server_info is None:
                print(f"[Client] ✗ Failed to locate file")
                return False
            
            # Download from the server Index told us about
            return self.download_from_content_server(
                server_info['ip'],
                server_info['port'],
                filename
            )
        
        else:
            # Phase 3: Direct download from first content server
            print(f"[Client] ⚠️  TESTING MODE: Connecting directly to Content Server 1")
            
            # Get first content server config
            server = CONTENT_SERVERS[0]
            
            return self.download_from_content_server(
                'localhost',
                server['tcp_port'],
                filename
            )



if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("  python3 client.py <filename>")
        sys.exit(1)
    
    filename = sys.argv[1]
    
    print("=" * 60)
    print(f"MICRO-CDN CLIENT - Downloading: {filename}")
    print("=" * 60)
    print()
    
    client = CDNClient()
    
    success = client.download_file(filename, use_index=True)
    
    print()
    if success:
        print("DOWNLOAD SUCCESSFUL")
        sys.exit(0)
    else:
        print("DOWNLOAD FAILED")
        sys.exit(1)