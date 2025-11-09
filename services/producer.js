const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid');

class ProducerService {
  constructor() {
    this.kafka = null;
    this.producer = null;
    this.isRunning = false;
    this.intervalId = null;
    this.currentSequence = 0;
    this.totalSent = 0;
    this.config = null;
  }

  async initialize(brokers, topic, messagesPerSecond) {
    try {
      this.config = {
        brokers: brokers.split(',').map(b => b.trim()),
        topic,
        messagesPerSecond: parseInt(messagesPerSecond),
      };

      this.kafka = new Kafka({
        clientId: 'kafka-test-producer',
        brokers: this.config.brokers,
      });

      this.producer = this.kafka.producer();
      await this.producer.connect();
      
      console.log('Producer connected successfully');
      return { success: true };
    } catch (error) {
      console.error('Failed to initialize producer:', error);
      return { success: false, error: error.message };
    }
  }

  async start() {
    if (this.isRunning) {
      return { success: false, error: 'Producer is already running' };
    }

    this.isRunning = true;
    this.currentSequence = 0;
    this.totalSent = 0;

    const interval = 1000 / this.config.messagesPerSecond; // milliseconds between messages

    const sendMessage = async () => {
      if (!this.isRunning) return;

      try {
        // Increment sequence continuously
        this.currentSequence++;

        const message = {
          sequence: this.currentSequence,
          timestamp: Date.now(),
          uuid: uuidv4(),
          value: this.currentSequence,
        };

        await this.producer.send({
          topic: this.config.topic,
          messages: [
            {
              key: message.sequence.toString(),
              value: JSON.stringify(message),
            },
          ],
        });

        this.totalSent++;

        // Broadcast stats
        if (global.broadcast) {
          global.broadcast({
            type: 'producer-stats',
            data: {
              totalSent: this.totalSent,
              currentSequence: this.currentSequence,
              lastMessage: message,
            },
          });
        }

        // Schedule next message
        if (this.isRunning) {
          setTimeout(sendMessage, interval);
        }
      } catch (error) {
        console.error('Failed to send message:', error);
        if (this.isRunning) {
          setTimeout(sendMessage, interval);
        }
      }
    };

    // Start sending messages
    sendMessage();

    return { success: true };
  }

  async stop() {
    this.isRunning = false;
    
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
    }

    return { success: true };
  }

  async disconnect() {
    this.isRunning = false;
    
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
    }

    if (this.producer) {
      await this.producer.disconnect();
      this.producer = null;
    }

    this.kafka = null;
    this.currentSequence = 0;
    this.totalSent = 0;

    return { success: true };
  }

  getStats() {
    return {
      isRunning: this.isRunning,
      totalSent: this.totalSent,
      currentSequence: this.currentSequence,
    };
  }
}

module.exports = new ProducerService();

