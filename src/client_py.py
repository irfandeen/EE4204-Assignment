import socket
import struct
import os

# Constants
SERVER_IP = "127.0.0.1"
PORT = 8080
TIMEOUT_SEC = 2

FIXED_BATCH_SIZE = 1

def read_config(filename):
    """Read configuration from a text file"""
    config = {}
    try:
        with open(filename, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):  # Skip empty lines and comments
                    key, value = line.split('=')
                    config[key.strip()] = int(value.strip())
        return config
    except IOError as e:
        print(f"Error reading config file: {e}")
        return None
    except ValueError as e:
        print(f"Error parsing config file: {e}")
        return None

def main():
    # Read configuration
    config = read_config('config.txt')
    if config is None:
        print("Failed to read configuration. Using defaults.")
        DATA_UNIT_SIZE = 100
        IS_VARYING_BATCH_SIZE = 1
        MAX_BATCH_SIZE = 3
    else:
        DATA_UNIT_SIZE = config.get('DATA_UNIT_SIZE', 100)
        IS_VARYING_BATCH_SIZE = config.get('IS_VARYING_BATCH_SIZE', 1)
        MAX_BATCH_SIZE = config.get('MAX_BATCH_SIZE', 3)
    
    print(f"Configuration: DATA_UNIT_SIZE={DATA_UNIT_SIZE}, IS_VARYING_BATCH_SIZE={IS_VARYING_BATCH_SIZE}, MAX_BATCH_SIZE={MAX_BATCH_SIZE}")
    
    total_packets = 0
    current_batch_size = 1
    
    # Read file "large_file.txt"
    try:
        fp = open("large_file.txt", "rb")
    except IOError as e:
        print(f"File open error: {e}")
        return 1
    
    # Create UDP socket
    sockfd = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    
    # Set socket timeout
    sockfd.settimeout(TIMEOUT_SEC)
    
    # Configure server address
    server_addr = (SERVER_IP, PORT)
    
    print(f"Connecting to server at {SERVER_IP}:{PORT}...")
    
    # Get file size
    fp.seek(0, os.SEEK_END)
    file_size = fp.tell()
    fp.seek(0, os.SEEK_SET)
    
    if file_size < 0:
        print("Failed to get file size")
        sockfd.close()
        fp.close()
        return 1
    
    print(f"File size: {file_size} bytes")
    
    # Send initial handshake packet with file size
    # Packet format: seq_num (1 byte), len (4 bytes), data (100 bytes)
    handshake_pkt = struct.pack('B', 255) + struct.pack('!I', file_size) + b'\x00' * DATA_UNIT_SIZE
    
    try:
        sockfd.sendto(handshake_pkt, server_addr)
    except socket.error as e:
        print(f"Failed to send handshake: {e}")
        sockfd.close()
        fp.close()
        return 1
    
    print(f"Sent handshake packet (seq: 255, file_size: {file_size})")
    print("Starting file transfer...")
    
    # Send file in data_unit_packet structures
    seq_num = 0
    
    buffer = fp.read(DATA_UNIT_SIZE)
    
    while len(buffer) > 0:
        # Determine batch size
        if IS_VARYING_BATCH_SIZE:
            batch_size = current_batch_size
        else:
            batch_size = FIXED_BATCH_SIZE
        
        packets_sent = 0
        
        # Send batch of packets
        while packets_sent < batch_size and len(buffer) > 0:
            # Prepare data packet
            data_pkt = struct.pack('B', seq_num) + struct.pack('!I', len(buffer)) + buffer
            # Pad to full packet size if needed
            if len(buffer) < DATA_UNIT_SIZE:
                data_pkt += b'\x00' * (DATA_UNIT_SIZE - len(buffer))
            
            # Send packet
            try:
                sockfd.sendto(data_pkt, server_addr)
            except socket.error as e:
                print(f"Send failed: {e}")
                sockfd.close()
                fp.close()
                return 1
            
            print(f"Sent packet {total_packets + 1} (seq: {seq_num}, len: {len(buffer)})")
            
            packets_sent += 1
            total_packets += 1
            seq_num = (seq_num + 1) % 3
            
            # Read next chunk for next packet
            buffer = fp.read(DATA_UNIT_SIZE)
        
        # Wait for ACK from server
        retry_count = 0
        while retry_count < 5:
            try:
                ack_data, _ = sockfd.recvfrom(1024)
                
                if len(ack_data) >= 2:
                    ack_seq_num, ack_len_rcvd = struct.unpack('BB', ack_data[:2])
                    print(f"Received ACK: seq_num={ack_seq_num}, len_rcvd={ack_len_rcvd}\n")
                    
                    # Check if all packets were acknowledged
                    if ack_len_rcvd == packets_sent:
                        break
                    else:
                        print(f"Incomplete ACK. Expected {packets_sent}, got {ack_len_rcvd}")
                
            except socket.timeout:
                print(f"ACK timeout. Retry {retry_count + 1}/5")
                retry_count += 1
            except socket.error as e:
                print(f"Receive ACK error: {e}")
                break
        
        if retry_count >= 5:
            print("Max retries reached. Aborting transfer.")
            break
        
        # Update batch size for next iteration (if varying)
        if IS_VARYING_BATCH_SIZE:
            current_batch_size += 1
            if current_batch_size > MAX_BATCH_SIZE:
                current_batch_size = 1
    
    print(f"File transfer complete. Total packets sent: {total_packets}")
    
    sockfd.close()
    fp.close()
    return 0

if __name__ == "__main__":
    exit(main())