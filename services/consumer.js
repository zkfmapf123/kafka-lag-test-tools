const { Kafka } = require('kafkajs');

class ConsumerService {
  constructor() {
    this.kafka = null;
    this.consumer = null;
    this.admin = null;
    this.isRunning = false;
    this.isPaused = false;  // pause 상태 추적
    this.totalReceived = 0;
    this.receivedSequences = new Set();
    this.expectedSequences = new Set();
    this.config = null;
    this.lastOffset = null;
    this.committedOffset = null;
  }

  async initialize(brokers, topic, groupId, fromBeginning = true) {
    try {
      this.config = {
        brokers: brokers.split(',').map(b => b.trim()),
        topic,
        groupId,
        fromBeginning: fromBeginning,
      };

      console.log(this.config)

      // Clear tracking sets
      this.receivedSequences.clear();
      this.expectedSequences.clear();

      this.kafka = new Kafka({
        clientId: 'kafka-test-consumer',
        brokers: this.config.brokers,
        connectionTimeout: 10000,
        requestTimeout: 30000,
        retry: {
          initialRetryTime: 300,
          retries: 8,
        },
      });

      // Consumer Group은 자동으로 생성됩니다
      this.consumer = this.kafka.consumer({ 
        groupId: this.config.groupId,
        sessionTimeout: 30000,
        heartbeatInterval: 3000,
        rebalanceTimeout: 60000,
        retry: {
          initialRetryTime: 300,
          retries: 8,
        },
      });

      this.admin = this.kafka.admin();
      
      await this.consumer.connect();
      await this.admin.connect();
      
      console.log(`Consumer connected successfully`);
      console.log(`Consumer Group '${this.config.groupId}' will be created automatically if it doesn't exist`);
      return { success: true, message: `Consumer Group '${this.config.groupId}' 연결 성공 (그룹이 없으면 자동 생성됨)` };
    } catch (error) {
      console.error('Failed to initialize consumer:', error);
      return { success: false, error: error.message };
    }
  }

  async start() {
    try {
      // 이미 실행 중이고 pause된 경우 → resume
      if (this.isRunning && this.isPaused) {
        console.log('Resuming paused consumer...');
        await this.consumer.resume([{ topic: this.config.topic }]);
        this.isPaused = false;
        console.log('Consumer resumed successfully');
        return { success: true };
      }

      // 이미 실행 중이고 pause도 안된 경우
      if (this.isRunning) {
        return { success: false, error: 'Consumer is already running' };
      }

      // 처음 시작하는 경우
      console.log(`Subscribing to topic: ${this.config.topic}`);
      
      // Subscribe with retry
      let subscribed = false;
      for (let i = 0; i < 3; i++) {
        try {
          await this.consumer.subscribe({ 
            topic: this.config.topic, 
            fromBeginning: this.config.fromBeginning 
          });
          console.log(`Subscribed to topic: ${this.config.topic}, fromBeginning: ${this.config.fromBeginning}`);
          subscribed = true;
          break;
        } catch (err) {
          console.log(`Subscribe attempt ${i + 1} failed, retrying...`);
          if (i === 2) throw err;
          await new Promise(resolve => setTimeout(resolve, 2000));
        }
      }

      if (!subscribed) {
        throw new Error('Failed to subscribe to topic');
      }

      console.log('Starting consumer run...');
      
      // Start consumer run (non-blocking)
      this.consumer.run({
        autoCommit: true,
        autoCommitInterval: 5000,
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const value = JSON.parse(message.value.toString());
            this.totalReceived++;
            this.receivedSequences.add(value.sequence);

            // Update last offset
            this.lastOffset = message.offset;

            // Broadcast stats
            if (global.broadcast) {
              global.broadcast({
                type: 'consumer-stats',
                data: {
                  totalReceived: this.totalReceived,
                  lastMessage: value,
                  partition,
                  offset: message.offset,
                },
              });
            }
          } catch (error) {
            console.error('Failed to process message:', error);
          }
        },
      }).catch(error => {
        console.error('Consumer run error:', error);
        this.isRunning = false;
        this.isPaused = false;
      });

      this.isRunning = true;
      this.isPaused = false;
      this.totalReceived = 0;
      this.receivedSequences.clear();

      console.log('Consumer is running');

      // Start lag monitoring with a delay
      setTimeout(() => {
        if (this.isRunning || this.isPaused) {
          this.startLagMonitoring();
        }
      }, 5000); // 5초 대기 후 lag 모니터링 시작

      return { success: true };
    } catch (error) {
      console.error('Failed to start consumer:', error);
      this.isRunning = false;
      this.isPaused = false;
      return { success: false, error: error.message };
    }
  }

  startLagMonitoring() {
    if (this.lagInterval) {
      clearInterval(this.lagInterval);
    }

    this.lagInterval = setInterval(async () => {
      // Stop되어도 Lag 모니터링은 계속 (Producer가 보내면 Lag 증가 확인)
      // if (!this.isRunning) return;  ← 이 체크 제거

      try {
        const lag = await this.getConsumerLag();
        
        // Calculate missing messages based on received sequences
        const missingSequences = this.findMissingSequences();

        if (global.broadcast) {
          global.broadcast({
            type: 'lag-stats',
            data: {
              lag: lag,
              missingCount: missingSequences.length,
              missingSequences: missingSequences.slice(0, 100), // Limit to first 100
            },
          });
        }
      } catch (error) {
        console.error('Failed to get consumer lag:', error);
      }
    }, 2000); // Check every 2 seconds
  }

  findMissingSequences() {
    if (this.receivedSequences.size === 0) {
      return [];
    }

    const receivedArray = Array.from(this.receivedSequences).sort((a, b) => a - b);
    const minSeq = receivedArray[0];
    const maxSeq = receivedArray[receivedArray.length - 1];

    const missing = [];
    for (let i = minSeq; i <= maxSeq; i++) {
      if (!this.receivedSequences.has(i)) {
        missing.push(i);
      }
    }

    return missing;
  }

  async getConsumerLag() {
    try {
      // 디버그 모드 (필요시 false로 변경)
      const DEBUG = true;  // 일시적으로 true로 설정
      
      if (DEBUG) {
        console.log('=== Fetching Lag ===');
        console.log('Consumer Group:', this.config.groupId);
        console.log('Topic:', this.config.topic);
      }
      
      // Get consumer group offsets with retry
      // resolveOffsets를 제거 (Consumer 실행 중일 때는 사용 불가)
      const groupOffsets = await this.admin.fetchOffsets({ 
        groupId: this.config.groupId,
      }).catch(err => {
        console.error('❌ Could not fetch group offsets:', err.message);
        console.error('Full error:', err);
        return [];
      });

      if (DEBUG) {
        console.log('Group Offsets:', JSON.stringify(groupOffsets, null, 2));
      }

      if (!groupOffsets || groupOffsets.length === 0) {
        if (DEBUG) console.warn('⚠️ No group offsets found - returning lag = 0');
        return 0;
      }

      // Get topic offsets (high water marks)
      const topicOffsets = await this.admin.fetchTopicOffsets(this.config.topic);
      
      if (DEBUG) {
        console.log('Topic Offsets (High Water Marks):', JSON.stringify(topicOffsets, null, 2));
      }

      let totalLag = 0;

      for (const topicGroup of groupOffsets) {
        if (DEBUG) {
          console.log(`Processing topic group:`, JSON.stringify(topicGroup, null, 2));
        }
        
        // KafkaJS fetchOffsets 응답 구조: { topic, partitions: [...] }
        const topicName = topicGroup.topic;
        const partitions = topicGroup.partitions || [];
        
        if (topicName !== this.config.topic) {
          if (DEBUG) {
            console.log(`  → Skipping topic ${topicName} (not our topic)`);
          }
          continue;
        }
        
        // 각 파티션 처리
        for (const partition of partitions) {
          const partitionNum = partition.partition;
          const partitionOffset = partition.offset;
          
          if (DEBUG) {
            console.log(`  → Processing partition ${partitionNum}, offset: ${partitionOffset}`);
          }
          
          // offset이 없거나 -1이면 스킵
          if (partitionOffset === undefined || partitionOffset === null || 
              partitionOffset === '-1' || partitionOffset === -1) {
            if (DEBUG) {
              console.log(`    → Skipping partition ${partitionNum} (offset not committed yet)`);
            }
            continue;
          }

          try {
            const consumerOffset = BigInt(partitionOffset);
            const topicPartition = topicOffsets.find(
              t => t.partition === partitionNum
            );
            
            if (topicPartition) {
              const highWaterMark = BigInt(topicPartition.high);
              const lag = highWaterMark - consumerOffset;
              
              if (DEBUG) {
                console.log(`    → Partition ${partitionNum}: HWM=${highWaterMark}, Consumer=${consumerOffset}, Lag=${lag}`);
              }
              
              if (lag > 0n) {
                totalLag += Number(lag);
              }
            } else {
              if (DEBUG) {
                console.warn(`    → No topic partition found for partition ${partitionNum}`);
              }
            }
          } catch (err) {
            console.error(`Error processing partition ${partitionNum}:`, err.message);
            if (DEBUG) {
              console.error('Partition data:', partition);
            }
          }
        }
      }

      // 최소한의 로그 (lag가 0이 아닐 때만)
      if (totalLag > 0 || DEBUG) {
        console.log(`📊 Lag: ${totalLag}`);
      }
      return totalLag;
    } catch (error) {
      console.error('❌ Failed to calculate lag:', error.message);
      console.error('Full error:', error);
      return 0;
    }
  }

  async stop() {
    console.log('Stopping consumer...');
    
    // Lag 모니터링은 계속 유지! (Producer가 계속 보내면 Lag 증가를 볼 수 있음)
    // if (this.lagInterval) {
    //   clearInterval(this.lagInterval);
    //   this.lagInterval = null;
    // }

    try {
      // Consumer를 명시적으로 pause 시킴
      if (this.consumer && this.isRunning) {
        await this.consumer.pause([{ topic: this.config.topic }]);
        this.isPaused = true;
        console.log('Consumer paused successfully - Lag monitoring continues');
      }
      return { success: true };
    } catch (error) {
      console.error('Error stopping consumer:', error);
      // 에러가 나도 성공으로 처리 (이미 멈춰있을 수 있음)
      return { success: true };
    }
  }

  async disconnect() {
    console.log('Disconnecting consumer...');
    
    this.isRunning = false;
    this.isPaused = false;
    
    if (this.lagInterval) {
      clearInterval(this.lagInterval);
      this.lagInterval = null;
    }

    try {
      // Consumer 중지
      if (this.consumer) {
        try {
          await this.consumer.stop();
          console.log('Consumer stopped');
        } catch (err) {
          console.warn('Consumer stop warning:', err.message);
        }
        
        try {
          await this.consumer.disconnect();
          console.log('Consumer disconnected');
        } catch (err) {
          console.warn('Consumer disconnect warning:', err.message);
        }
        
        this.consumer = null;
      }

      // Admin 연결 해제
      if (this.admin) {
        try {
          await this.admin.disconnect();
          console.log('Admin disconnected');
        } catch (err) {
          console.warn('Admin disconnect warning:', err.message);
        }
        this.admin = null;
      }

      this.kafka = null;
      this.totalReceived = 0;
      this.receivedSequences.clear();

      console.log('Consumer fully disconnected');
      return { success: true };
    } catch (error) {
      console.error('Error during disconnect:', error);
      // 강제로 정리
      this.consumer = null;
      this.admin = null;
      this.kafka = null;
      return { success: true, warning: 'Forced disconnect due to error' };
    }
  }

  getStats() {
    const missingSequences = this.findMissingSequences();

    return {
      isRunning: this.isRunning,
      totalReceived: this.totalReceived,
      missingCount: missingSequences.length,
      missingSequences: missingSequences.slice(0, 100),
    };
  }
}

module.exports = new ConsumerService();

