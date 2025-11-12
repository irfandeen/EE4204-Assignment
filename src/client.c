#include "headsock.h"

#define SERVER_IP "127.0.0.1"
#define PORT 8080
#define TIMEOUT_SEC 2

int main() {
    int sockfd;
    struct sockaddr_in server_addr;
    socklen_t server_len = sizeof(server_addr);
    data_unit_packet data_pkt;
    ack_packet ack_pkt;
    char buffer[DATA_UNIT_SIZE];
    size_t bytes_read;
    uint8_t batch_size;
    uint8_t packets_sent;
    int retry_count;
    struct timeval tv;
    
    // Read file "large_file.txt"
    FILE *fp = fopen("large_file.txt", "rb");
    if (fp == NULL) {
        perror("File open error");
        exit(1);
    }
    
    // Create UDP socket
    sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) {
        perror("Socket creation failed");
        fclose(fp);
        exit(1);
    }
    
    // Set socket timeout
    tv.tv_sec = TIMEOUT_SEC;
    tv.tv_usec = 0;
    if (setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) < 0) {
        perror("Setsockopt failed");
        close(sockfd);
        fclose(fp);
        exit(1);
    }
    
    // Configure server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(PORT);
    // Manually set 127.0.0.1 (localhost)
    server_addr.sin_addr.s_addr = htonl(0x7F000001); // 127.0.0.1 in hex
    
    printf("Connecting to server at %s:%d...\n", SERVER_IP, PORT);
    printf("Starting file transfer...\n");
    
    // Send file in data_unit_packet structures
    uint8_t seq_num = 0;
    int total_packets = 0;
    uint8_t current_batch_size = 1; // Start with batch size of 1
    
    while ((bytes_read = fread(buffer, 1, DATA_UNIT_SIZE, fp)) > 0) {
        // Determine batch size
        if (IS_VARYING_BATCH_SIZE) {
            batch_size = current_batch_size;
        } else {
            batch_size = 1; // Fixed batch size of 1
        }
        
        packets_sent = 0;
        
        // Send batch of packets
        while (packets_sent < batch_size && bytes_read > 0) {
            // Prepare data packet
            data_pkt.seq_num = seq_num;
            data_pkt.len = htonl((uint32_t)bytes_read);
            memcpy(data_pkt.data, buffer, bytes_read);
            
            // Send packet
            if (sendto(sockfd, &data_pkt, sizeof(data_pkt), 0,
                      (struct sockaddr *)&server_addr, server_len) < 0) {
                perror("Send failed");
                close(sockfd);
                fclose(fp);
                exit(1);
            }
            
            printf("Sent packet %d (seq: %d, len: %zu)\n", 
                   total_packets + 1, seq_num, bytes_read);
            
            packets_sent++;
            total_packets++;
            seq_num = (seq_num + 1) % 3; // Cycle through 0, 1, 2
            
            // Read next chunk if we haven't reached batch size
            if (packets_sent < batch_size) {
                bytes_read = fread(buffer, 1, DATA_UNIT_SIZE, fp);
                if (bytes_read == 0) break; // End of file
            } else {
                break;
            }
        }
        
        // Wait for ACK from server
        retry_count = 0;
        while (retry_count < 5) {
            ssize_t n = recvfrom(sockfd, &ack_pkt, sizeof(ack_pkt), 0,
                                (struct sockaddr *)&server_addr, &server_len);
            
            if (n > 0) {
                printf("Received ACK: seq_num=%d, len_rcvd=%d\n\n", 
                       ack_pkt.seq_num, ack_pkt.len_rcvd);
                
                // Check if all packets were acknowledged
                if (ack_pkt.len_rcvd == packets_sent) {
                    break; // Move to next batch
                } else {
                    printf("Incomplete ACK. Expected %d, got %d\n", 
                           packets_sent, ack_pkt.len_rcvd);
                    // In a real implementation, retransmit missing packets
                }
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                printf("ACK timeout. Retry %d/5\n", retry_count + 1);
                retry_count++;
            } else {
                perror("Receive ACK error");
                break;
            }
        }
        
        if (retry_count >= 5) {
            printf("Max retries reached. Aborting transfer.\n");
            break;
        }
        
        // Update batch size for next iteration (if varying)
        if (IS_VARYING_BATCH_SIZE) {
            current_batch_size++;
            if (current_batch_size > MAX_BATCH_SIZE) {
                current_batch_size = 1; // Cycle back to 1
            }
        }
        
        // Read next chunk for next batch
        bytes_read = fread(buffer, 1, DATA_UNIT_SIZE, fp);
    }
    
    printf("File transfer complete. Total packets sent: %d\n", total_packets);
    
    close(sockfd);
    fclose(fp);
    return 0;
}