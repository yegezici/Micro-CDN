
import socket
import threading
import time
from datetime import datetime
from config import *


class MonitorServer:
    def __init__(self):
        self.servers = {}
        self.servers_lock = threading.Lock()
        
        # Statistics tracking
        self.stats = {
            'total_heartbeats': 0,
            'server_failures': 0,
            'start_time': time.time()
        }
        self.stats_lock = threading.Lock()
        
        # UDP socket for receiving heartbeats
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.bind((MONITOR_HOST, MONITOR_UDP_PORT))
        
        # TCP socket for queries from Index Server
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind((MONITOR_HOST, MONITOR_TCP_PORT))
        self.tcp_socket.listen(5)
        
        # Admin console socket
        self.admin_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.admin_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.admin_socket.bind((MONITOR_HOST, ADMIN_PORT))
        self.admin_socket.listen(5)
        
        self.index_server_connection = None
        self.index_connection_lock = threading.Lock()
        print("-Monitor server has initialized.")
        print(f"[Monitor] Started on UDP port {MONITOR_UDP_PORT}, TCP port {MONITOR_TCP_PORT}")
        print(f"[Monitor] Admin console available on port {ADMIN_PORT}")
    
    
    def handle_heartbeat(self, data, addr):
        """Process incoming heartbeat from content server"""
        try:
            parts = data.decode().strip().split()
            
            if parts[0] != MSG_HEARTBEAT or len(parts) != 6:
                print(f"[Monitor] Invalid heartbeat from {addr}")
                return
            
            server_id = parts[1]
            ip = parts[2]
            tcp_port = int(parts[3])
            load = int(parts[4])
            num_files = int(parts[5])
            
            with self.stats_lock:
                self.stats['total_heartbeats'] += 1
            
            with self.servers_lock:
                was_dead = server_id in self.servers and self.servers[server_id]['status'] == STATUS_DEAD
                
                self.servers[server_id] = {
                    'ip': ip,
                    'tcp_port': tcp_port,
                    'last_heartbeat': time.time(),
                    'load': load,
                    'num_files': num_files,
                    'status': STATUS_ALIVE
                }
                
                if was_dead:
                    print(f"[Monitor] Server {server_id} is back online!")
                else:
                    print(f"[Monitor] Heartbeat from {server_id} - Load: {load}, Files: {num_files}")
        
        except Exception as e:
            print(f"[Monitor] Error processing heartbeat: {e}")
    
    
    def udp_listener(self):
        """Thread that listens for UDP heartbeats"""
        print("[Monitor] UDP listener started")
        while True:
            try:
                data, addr = self.udp_socket.recvfrom(BUFFER_SIZE)
                self.handle_heartbeat(data, addr)
            except Exception as e:
                print(f"[Monitor] UDP listener error: {e}")
    
    
    def check_server_health(self):
        """Thread that periodically checks for dead servers"""
        print("[Monitor] Health checker started")
        while True:
            time.sleep(MONITOR_CHECK_INTERVAL)
            current_time = time.time()
            
            with self.servers_lock:
                for server_id, info in self.servers.items():
                    if info['status'] == STATUS_ALIVE:
                        time_since_heartbeat = current_time - info['last_heartbeat']
                        
                        if time_since_heartbeat > HEARTBEAT_TIMEOUT:
                            print(f"[Monitor] ⚠️  Server {server_id} is DEAD (no heartbeat for {time_since_heartbeat:.1f}s)")
                            info['status'] = STATUS_DEAD
                            with self.stats_lock:
                                self.stats['server_failures'] += 1
                            self.notify_index_server_failure(server_id)
    
    
    def notify_index_server_failure(self, server_id):
        """Send failure notification to Index Server"""
        try:
            with self.index_connection_lock:
                if self.index_server_connection:
                    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    message = f"{MSG_SERVER_DOWN} {server_id} {timestamp}\n"
                    self.index_server_connection.sendall(message.encode())
                    print(f"[Monitor] Notified Index Server about {server_id} failure")
        except Exception as e:
            print(f"[Monitor] Failed to notify Index Server: {e}")
            self.index_server_connection = None
    
    
    def handle_tcp_client(self, client_socket, addr):
        """Handle TCP queries/connection from Index Server"""
        try:
            print(f"[Monitor] TCP connection from {addr}")
            
            with self.index_connection_lock:
                self.index_server_connection = client_socket
            
            while True:
                data = client_socket.recv(BUFFER_SIZE)
                if not data:
                    break
                
                message = data.decode().strip()
                print(f"[Monitor] Received: {message}")
                
                if message == MSG_LIST_SERVERS:
                    response = self.get_server_list()
                    client_socket.sendall(response.encode())
                else:
                    client_socket.sendall(f"{MSG_ERROR_UNKNOWN_COMMAND}\n".encode())
        
        except Exception as e:
            print(f"[Monitor] TCP client error: {e}")
        finally:
            with self.index_connection_lock:
                if self.index_server_connection == client_socket:
                    self.index_server_connection = None
            client_socket.close()
            print(f"[Monitor] TCP connection closed from {addr}")
    
    
    def get_server_list(self):
        """Generate server list response for LIST_SERVERS query"""
        with self.servers_lock:
            response = ""
            for server_id, info in self.servers.items():
                response += f"{MSG_SERVER} {server_id} {info['ip']} {info['tcp_port']} {info['load']} {info['status']}\n"
            response += f"{MSG_END}\n"
            return response
    
    
    def tcp_listener(self):
        """Thread that listens for TCP connections from Index Server"""
        print("[Monitor] TCP listener started")
        while True:
            try:
                client_socket, addr = self.tcp_socket.accept()
                threading.Thread(target=self.handle_tcp_client, args=(client_socket, addr), daemon=True).start()
            except Exception as e:
                print(f"[Monitor] TCP listener error: {e}")
    
    
    def run(self):
        """Start all server threads"""
        threading.Thread(target=self.udp_listener, daemon=True).start()
        threading.Thread(target=self.check_server_health, daemon=True).start()
        threading.Thread(target=self.admin_listener, daemon=True).start()
        self.tcp_listener()
    
    
    def admin_listener(self):
        """Thread that listens for admin console connections"""
        print("[Monitor] Admin console listener started")
        while True:
            try:
                client_socket, addr = self.admin_socket.accept()
                threading.Thread(
                    target=self.handle_admin_client,
                    args=(client_socket, addr),
                    daemon=True
                ).start()
            except Exception as e:
                print(f"[Monitor] Admin listener error: {e}")
    
    
    def handle_admin_client(self, client_socket, addr):
        """Handle admin console connection"""
        try:
            print(f"[Monitor] Admin connected from {addr}")
            
            # Send welcome message
            welcome = "\n" + "=" * 50 + "\n"
            welcome += "   MICRO-CDN ADMIN CONSOLE\n"
            welcome += "=" * 50 + "\n"
            welcome += "Commands: HELP, STATUS, SERVERS, STATS, QUIT\n"
            welcome += "=" * 50 + "\n\n"
            welcome += "admin> "
            client_socket.sendall(welcome.encode())
            
            while True:
                data = client_socket.recv(BUFFER_SIZE)
                if not data:
                    break
                
                command = data.decode().strip().upper()
                
                if command == "QUIT" or command == "EXIT":
                    client_socket.sendall("Goodbye!\n".encode())
                    break
                
                response = self.process_admin_command(command)
                response += "\nadmin> "
                client_socket.sendall(response.encode())
        
        except Exception as e:
            print(f"[Monitor] Admin client error: {e}")
        finally:
            client_socket.close()
            print(f"[Monitor] Admin disconnected from {addr}")
    
    
    def process_admin_command(self, command):
        """Process admin console command and return response"""
        if command == "HELP":
            return self.admin_help()
        elif command == "STATUS":
            return self.admin_status()
        elif command == "SERVERS":
            return self.admin_servers()
        elif command == "STATS":
            return self.admin_stats()
        else:
            return f"Unknown command: {command}\nType HELP for available commands."
    
    
    def admin_help(self):
        """Return help message"""
        help_text = """
Available Commands:
-------------------
  HELP    - Show this help message
  STATUS  - Show system overview
  SERVERS - Show detailed server information
  STATS   - Show statistics
  QUIT    - Close admin console
"""
        return help_text
    
    
    def admin_status(self):
        """Return system status overview"""
        with self.servers_lock:
            total_servers = len(self.servers)
            alive_servers = sum(1 for s in self.servers.values() if s['status'] == STATUS_ALIVE)
            dead_servers = total_servers - alive_servers
            total_load = sum(s['load'] for s in self.servers.values() if s['status'] == STATUS_ALIVE)
            total_files = sum(s['num_files'] for s in self.servers.values() if s['status'] == STATUS_ALIVE)
        
        with self.stats_lock:
            uptime = time.time() - self.stats['start_time']
            hours = int(uptime // 3600)
            minutes = int((uptime % 3600) // 60)
            seconds = int(uptime % 60)
        
        status = f"""
╔══════════════════════════════════════════════════╗
║              SYSTEM STATUS                       ║
╠══════════════════════════════════════════════════╣
║  Uptime: {hours:02d}:{minutes:02d}:{seconds:02d}                               ║
║  Total Servers: {total_servers:<4}                             ║
║  ├─ Alive: {alive_servers:<4}                                 ║
║  └─ Dead:  {dead_servers:<4}                                 ║
║  Total Active Clients: {total_load:<4}                       ║
║  Total Files: {total_files:<4}                              ║
╚══════════════════════════════════════════════════╝
"""
        return status
    
    
    def admin_servers(self):
        """Return detailed server information"""
        with self.servers_lock:
            if not self.servers:
                return "\nNo servers registered.\n"
            
            response = "\n┌────────┬───────────────────┬────────┬────────┬──────────┬─────────────────────┐\n"
            response += "│ Server │ Address           │ Load   │ Files  │ Status   │ Last Heartbeat      │\n"
            response += "├────────┼───────────────────┼────────┼────────┼──────────┼─────────────────────┤\n"
            
            for server_id, info in self.servers.items():
                address = f"{info['ip']}:{info['tcp_port']}"
                status_icon = "✓ ALIVE" if info['status'] == STATUS_ALIVE else "✗ DEAD "
                last_hb = datetime.fromtimestamp(info['last_heartbeat']).strftime("%Y-%m-%d %H:%M:%S")
                
                response += f"│ {server_id:<6} │ {address:<17} │ {info['load']:<6} │ {info['num_files']:<6} │ {status_icon} │ {last_hb} │\n"
            
            response += "└────────┴───────────────────┴────────┴────────┴──────────┴─────────────────────┘\n"
        
        return response
    
    
    def admin_stats(self):
        """Return system statistics"""
        with self.stats_lock:
            uptime = time.time() - self.stats['start_time']
            total_heartbeats = self.stats['total_heartbeats']
            server_failures = self.stats['server_failures']
        
        with self.servers_lock:
            alive_count = sum(1 for s in self.servers.values() if s['status'] == STATUS_ALIVE)
        
        # Calculate heartbeats per minute
        minutes = uptime / 60 if uptime > 0 else 1
        hb_per_min = total_heartbeats / minutes
        
        stats = f"""
╔══════════════════════════════════════════════════╗
║              STATISTICS                          ║
╠══════════════════════════════════════════════════╣
║  Total Heartbeats Received: {total_heartbeats:<10}            ║
║  Heartbeats per Minute:     {hb_per_min:<10.1f}            ║
║  Server Failures Detected:  {server_failures:<10}            ║
║  Currently Active Servers:  {alive_count:<10}            ║
╚══════════════════════════════════════════════════╝
"""
        return stats


if __name__ == "__main__":    
    server = MonitorServer()
    
    try:
        server.run()
    except KeyboardInterrupt:
        print("\n[Monitor] Shutting down...")