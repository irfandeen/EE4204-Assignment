import socket
import struct
import time

# Constants
PORT = 8080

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
    total_bytes = 0
    transfer_started = False
    expected_seq = 0
    current_batch_size = 1
    
    # Open output file
    try:
        fp = open("my_received_file.txt", "wb")
    except IOError as e:
        print(f"File open error: {e}")
        return 1
    
    # Create UDP socket
    sockfd = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    
    # Bind socket
    server_addr = ('0.0.0.0', PORT)
    try:
        sockfd.bind(server_addr)
    except socket.error as e:
        print(f"Bind failed: {e}")
        fp.close()
        return 1
    
    # Receive initial handshake packet with file size
    try:
        data, client_addr = sockfd.recvfrom(65535)  # Max UDP packet size
    except socket.error as e:
        print(f"Failed to receive handshake: {e}")
        sockfd.close()
        fp.close()
        return 1
    
    # Unpack handshake packet: seq_num (1 byte), len (4 bytes), data (100 bytes)
    seq_num = struct.unpack('B', data[0:1])[0]
    expected_file_size = struct.unpack('!I', data[1:5])[0]
    
    # Verify handshake packet has seq_num = 255
    if seq_num != 255:
        print(f"Error: Expected handshake packet (seq: 255), got seq: {seq_num}")
        sockfd.close()
        fp.close()
        return 1
    
    # Set socket timeout AFTER handshake to handle incomplete batches
    sockfd.settimeout(0.5)  # 500ms timeout
    
    # Receive file data in batches
    while True:
        # Determine expected batch size based on configuration
        if IS_VARYING_BATCH_SIZE:
            packets_in_batch = current_batch_size
        else:
            packets_in_batch = FIXED_BATCH_SIZE
        
        # Receive the expected number of packets in this batch
        received_in_batch = 0
        for i in range(packets_in_batch):
            try:
                data, _ = sockfd.recvfrom(65535)  # Max UDP packet size
            except socket.timeout:
                # Timeout means no more packets in this batch
                # This is normal for the last incomplete batch
                # Break but still send ACK for packets received so far
                break
            except socket.error as e:
                print(f"Receive error: {e}")
                sockfd.close()
                fp.close()
                return 1
            
            if len(data) == 0:
                break
            
            # Start timer on first packet received
            if not transfer_started:
                start_time = time.perf_counter()
                transfer_started = True
            
            # Unpack packet: seq_num (1 byte), len (4 bytes), data (100 bytes)
            pkt_seq_num = struct.unpack('B', data[0:1])[0]
            data_len = struct.unpack('!I', data[1:5])[0]
            pkt_data = data[5:5+data_len]
            
            # Check sequence number
            if pkt_seq_num != expected_seq:
                pass  # Silently handle sequence mismatch
            
            # Write data to file
            try:
                fp.write(pkt_data)
            except IOError as e:
                print(f"File write error: {e}")
                sockfd.close()
                fp.close()
                return 1
            
            total_bytes += data_len
            received_in_batch += 1
            total_packets += 1
            expected_seq = (expected_seq + 1) % 3
            
            # Check if received all expected bytes
            if total_bytes >= expected_file_size:
                break
        
        # didn't receive any packets, transfer is complete
        if received_in_batch == 0:
            break
        
        # Check if received all expected bytes
        if total_bytes >= expected_file_size:
            # Send final ACK
            ack_pkt = struct.pack('BB', 1, received_in_batch)
            sockfd.sendto(ack_pkt, client_addr)
            break
        
        # Send ACK for the batch
        ack_pkt = struct.pack('BB', 1, received_in_batch)
        try:
            sockfd.sendto(ack_pkt, client_addr)
        except socket.error as e:
            print(f"Failed to send ACK: {e}")
            sockfd.close()
            fp.close()
            return 1
        
        # Update batch size for next iteration (if varying)
        if IS_VARYING_BATCH_SIZE:
            current_batch_size += 1
            if current_batch_size > MAX_BATCH_SIZE:
                current_batch_size = 1
    
    # Calculate and display statistics
    end_time = time.perf_counter()
    transfer_time = end_time - start_time
    throughput = (total_bytes * 8.0) / transfer_time
    
    # Output only required statistics
    print(f"IS VARYING BATCH: {IS_VARYING_BATCH_SIZE}")
    print(f"DATA UNIT SIZE: {DATA_UNIT_SIZE} bytes")
    # print throughput with 3 decimal places
    print(f"THROUGHPUT: {throughput / 1000000:.3f} Mbps")
    print(f"TRANSFER TIME: {transfer_time * 1000:.3f} ms")
    
    sockfd.close()
    fp.close()
    return 0

if __name__ == "__main__":
    exit(main())