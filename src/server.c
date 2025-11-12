#include "headsock.h"

#define PORT 8080

int main() {
    int sockfd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);
    data_unit_packet data_pkt;
    ack_packet ack_pkt;
    int total_packets = 0;
    uint8_t expected_seq = 0;
    uint8_t packets_in_batch;
    uint8_t current_batch_size = 1; // Track expected batch size
    
    // Open output file
    FILE *fp = fopen("my_received_file.txt", "wb");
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
    
    // Configure server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(PORT);
    
    // Bind socket
    if (bind(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Bind failed");
        close(sockfd);
        fclose(fp);
        exit(1);
    }
    
    printf("Server listening on port %d...\n", PORT);
    printf("Waiting for client connection...\n");
    
    // Receive file data in batches
    while (1) {
        // Determine expected batch size based on configuration
        if (IS_VARYING_BATCH_SIZE) {
            packets_in_batch = current_batch_size;
        } else {
            packets_in_batch = 1; // Fixed batch size of 1
        }
        
        printf("Expecting batch of %d packet(s)...\n", packets_in_batch);
        
        // Receive the expected number of packets in this batch
        uint8_t received_in_batch = 0;
        for (uint8_t i = 0; i < packets_in_batch; i++) {
            ssize_t n = recvfrom(sockfd, &data_pkt, sizeof(data_pkt), 0,
                                (struct sockaddr *)&client_addr, &client_len);
            
            if (n < 0) {
                perror("Receive error");
                close(sockfd);
                fclose(fp);
                exit(1);
            }
            
            if (n == 0) {
                printf("Connection closed\n");
                // Don't break, keep waiting for more data
                received_in_batch = 0;
                break;
            }
            
            // Convert length from network byte order
            uint32_t data_len = ntohl(data_pkt.len);
            
            printf("Received packet %d (seq: %d, len: %u)\n", 
                   total_packets + 1, data_pkt.seq_num, data_len);
            
            // Check sequence number
            if (data_pkt.seq_num != expected_seq) {
                printf("Warning: Expected seq %d, got %d\n", 
                       expected_seq, data_pkt.seq_num);
            }
            
            // Write data to file
            size_t written = fwrite(data_pkt.data, 1, data_len, fp);
            if (written != data_len) {
                perror("File write error");
                close(sockfd);
                fclose(fp);
                exit(1);
            }
            
            received_in_batch++;
            total_packets++;
            expected_seq = (expected_seq + 1) % 3; // Cycle through 0, 1, 2
        }
        
        // If we didn't receive any packets, transfer is complete
        if (received_in_batch == 0) {
            printf("No more packets received. Transfer complete.\n");
            break;
        }
        
        // Send ACK for the batch
        ack_pkt.seq_num = 1; // Always set to 1 as per specification
        ack_pkt.len_rcvd = received_in_batch;
        
        if (sendto(sockfd, &ack_pkt, sizeof(ack_pkt), 0,
                  (struct sockaddr *)&client_addr, client_len) < 0) {
            perror("Failed to send ACK");
            close(sockfd);
            fclose(fp);
            exit(1);
        }
        
        printf("Sent ACK: seq_num=%d, len_rcvd=%d\n\n", 
               ack_pkt.seq_num, ack_pkt.len_rcvd);
        
        // Update batch size for next iteration (if varying)
        if (IS_VARYING_BATCH_SIZE) {
            current_batch_size++;
            if (current_batch_size > MAX_BATCH_SIZE) {
                current_batch_size = 1; // Cycle back to 1
            }
        }
    }
    
    printf("File transfer complete. Total packets received: %d\n", total_packets);
    printf("File saved as: my_received_file.txt\n");
    
    close(sockfd);
    fclose(fp);
    return 0;
}