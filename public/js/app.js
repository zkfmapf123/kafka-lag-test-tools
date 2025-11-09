// WebSocket connection
let ws = null;
let producerInitialized = false;
let consumerInitialized = false;
let producerRunning = false;
let consumerRunning = false;

// Initialize WebSocket connection
function initWebSocket() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const wsUrl = `${protocol}//${window.location.host}`;
  
  ws = new WebSocket(wsUrl);

  ws.onopen = () => {
    console.log('WebSocket connected');
    updateWSStatus('connected');
  };

  ws.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data);
      handleWebSocketMessage(data);
    } catch (error) {
      console.error('Failed to parse WebSocket message:', error);
    }
  };

  ws.onerror = (error) => {
    console.error('WebSocket error:', error);
    updateWSStatus('error');
  };

  ws.onclose = () => {
    console.log('WebSocket disconnected');
    updateWSStatus('disconnected');
    // Reconnect after 3 seconds
    setTimeout(initWebSocket, 3000);
  };
}

function updateWSStatus(status) {
  const statusEl = document.getElementById('ws-status');
  switch (status) {
    case 'connected':
      statusEl.textContent = '🟢 WebSocket: Connected';
      statusEl.style.color = '#48bb78';
      break;
    case 'disconnected':
      statusEl.textContent = '🔴 WebSocket: Disconnected';
      statusEl.style.color = '#f56565';
      break;
    case 'error':
      statusEl.textContent = '🟠 WebSocket: Error';
      statusEl.style.color = '#ed8936';
      break;
  }
}

function handleWebSocketMessage(data) {
  switch (data.type) {
    case 'producer-stats':
      updateProducerStats(data.data);
      break;
    case 'consumer-stats':
      updateConsumerStats(data.data);
      break;
    case 'lag-stats':
      updateLagStats(data.data);
      break;
  }
}

function updateProducerStats(stats) {
  document.getElementById('total-sent').textContent = stats.totalSent.toLocaleString();
  document.getElementById('current-sequence').textContent = stats.currentSequence.toLocaleString();
  
  if (stats.lastMessage) {
    document.getElementById('last-sent-message').textContent = 
      JSON.stringify(stats.lastMessage, null, 2);
  }
}

function updateConsumerStats(stats) {
  document.getElementById('total-received').textContent = stats.totalReceived.toLocaleString();
  
  if (stats.lastMessage) {
    document.getElementById('last-received-message').textContent = 
      JSON.stringify(stats.lastMessage, null, 2);
  }
}

function updateLagStats(stats) {
  document.getElementById('consumer-lag').textContent = stats.lag.toLocaleString();
  document.getElementById('missing-count').textContent = stats.missingCount.toLocaleString();
  
  if (stats.missingSequences && stats.missingSequences.length > 0) {
    document.getElementById('missing-sequences').textContent = 
      stats.missingSequences.join(', ') + 
      (stats.missingCount > stats.missingSequences.length ? '...' : '');
  } else {
    document.getElementById('missing-sequences').textContent = 'None';
  }
}

// Update estimated calculations
function updateEstimations() {
  const speed = parseInt(document.getElementById('messages-per-second').value) || 100;
  
  // Update display values
  document.getElementById('speed-display').textContent = speed.toLocaleString();
  
  // Calculate per minute and 10 minutes
  const perMinute = speed * 60;
  const per10Min = speed * 600;
  
  document.getElementById('calc-per-minute').textContent = perMinute.toLocaleString();
  document.getElementById('calc-per-10min').textContent = per10Min.toLocaleString();
}

// Producer functions
async function initProducer() {
  const brokers = document.getElementById('producer-brokers').value;
  const topic = document.getElementById('producer-topic').value;
  const messagesPerSecond = document.getElementById('messages-per-second').value;

  if (!brokers || !topic || !messagesPerSecond) {
    alert('모든 Producer 필드를 입력해주세요');
    return;
  }

  try {
    const response = await fetch('/api/producer/init', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ brokers, topic, messagesPerSecond }),
    });

    const result = await response.json();
    
    if (result.success) {
      producerInitialized = true;
      updateProducerButtons();
      document.getElementById('producer-status').textContent = 'Initialized';
      alert('Producer가 초기화되었습니다');
    } else {
      alert('Producer 초기화 실패: ' + result.error);
    }
  } catch (error) {
    alert('Producer 초기화 오류: ' + error.message);
  }
}

async function startProducer() {
  try {
    const response = await fetch('/api/producer/start', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      producerRunning = true;
      updateProducerButtons();
      document.getElementById('producer-status').textContent = 'Running';
    } else {
      alert('Producer 시작 실패: ' + result.error);
    }
  } catch (error) {
    alert('Producer 시작 오류: ' + error.message);
  }
}

async function stopProducer() {
  try {
    const response = await fetch('/api/producer/stop', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      producerRunning = false;
      updateProducerButtons();
      document.getElementById('producer-status').textContent = 'Stopped';
    } else {
      alert('Producer 중지 실패: ' + result.error);
    }
  } catch (error) {
    alert('Producer 중지 오류: ' + error.message);
  }
}

async function disconnectProducer() {
  try {
    const response = await fetch('/api/producer/disconnect', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      producerInitialized = false;
      producerRunning = false;
      updateProducerButtons();
      document.getElementById('producer-status').textContent = 'Not Connected';
      document.getElementById('total-sent').textContent = '0';
      document.getElementById('current-sequence').textContent = '0';
      document.getElementById('last-sent-message').textContent = '-';
    } else {
      alert('Producer 연결 해제 실패: ' + result.error);
    }
  } catch (error) {
    alert('Producer 연결 해제 오류: ' + error.message);
  }
}

function updateProducerButtons() {
  document.getElementById('producer-init').disabled = producerInitialized;
  document.getElementById('producer-start').disabled = !producerInitialized || producerRunning;
  document.getElementById('producer-stop').disabled = !producerRunning;
  document.getElementById('producer-disconnect').disabled = !producerInitialized || producerRunning;
}

// Consumer functions
async function initConsumer() {
  const brokers = document.getElementById('consumer-brokers').value;
  const topic = document.getElementById('consumer-topic').value;
  const groupId = document.getElementById('consumer-group').value;

  if (!brokers || !topic || !groupId) {
    alert('모든 Consumer 필드를 입력해주세요');
    return;
  }

  try {
    const response = await fetch('/api/consumer/init', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ brokers, topic, groupId }),
    });

    const result = await response.json();
    
    if (result.success) {
      consumerInitialized = true;
      updateConsumerButtons();
      document.getElementById('consumer-status').textContent = 'Initialized';
      alert('Consumer가 초기화되었습니다');
    } else {
      alert('Consumer 초기화 실패: ' + result.error);
    }
  } catch (error) {
    alert('Consumer 초기화 오류: ' + error.message);
  }
}

async function startConsumer() {
  try {
    const response = await fetch('/api/consumer/start', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      consumerRunning = true;
      updateConsumerButtons();
      document.getElementById('consumer-status').textContent = 'Running';
    } else {
      alert('Consumer 시작 실패: ' + result.error);
    }
  } catch (error) {
    alert('Consumer 시작 오류: ' + error.message);
  }
}

async function stopConsumer() {
  try {
    const response = await fetch('/api/consumer/stop', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      consumerRunning = false;
      updateConsumerButtons();
      document.getElementById('consumer-status').textContent = 'Stopped';
    } else {
      alert('Consumer 중지 실패: ' + result.error);
    }
  } catch (error) {
    alert('Consumer 중지 오류: ' + error.message);
  }
}

async function disconnectConsumer() {
  try {
    const response = await fetch('/api/consumer/disconnect', {
      method: 'POST',
    });

    const result = await response.json();
    
    if (result.success) {
      consumerInitialized = false;
      consumerRunning = false;
      updateConsumerButtons();
      document.getElementById('consumer-status').textContent = 'Not Connected';
      document.getElementById('total-received').textContent = '0';
      document.getElementById('last-received-message').textContent = '-';
      document.getElementById('consumer-lag').textContent = '0';
      document.getElementById('missing-count').textContent = '0';
      document.getElementById('missing-sequences').textContent = '-';
    } else {
      alert('Consumer 연결 해제 실패: ' + result.error);
    }
  } catch (error) {
    alert('Consumer 연결 해제 오류: ' + error.message);
  }
}

function updateConsumerButtons() {
  document.getElementById('consumer-init').disabled = consumerInitialized;
  document.getElementById('consumer-start').disabled = !consumerInitialized || consumerRunning;
  document.getElementById('consumer-stop').disabled = !consumerRunning;
  document.getElementById('consumer-disconnect').disabled = !consumerInitialized || consumerRunning;
}

// Event listeners
document.addEventListener('DOMContentLoaded', () => {
  // Initialize WebSocket
  initWebSocket();

  // Producer buttons
  document.getElementById('producer-init').addEventListener('click', initProducer);
  document.getElementById('producer-start').addEventListener('click', startProducer);
  document.getElementById('producer-stop').addEventListener('click', stopProducer);
  document.getElementById('producer-disconnect').addEventListener('click', disconnectProducer);

  // Consumer buttons
  document.getElementById('consumer-init').addEventListener('click', initConsumer);
  document.getElementById('consumer-start').addEventListener('click', startConsumer);
  document.getElementById('consumer-stop').addEventListener('click', stopConsumer);
  document.getElementById('consumer-disconnect').addEventListener('click', disconnectConsumer);

  // Speed preset buttons - 프리셋 버튼 클릭 시 적용
  document.querySelectorAll('[data-speed]').forEach(btn => {
    btn.addEventListener('click', (e) => {
      e.preventDefault(); // 폼 제출 방지
      const speed = e.target.getAttribute('data-speed');
      const input = document.getElementById('messages-per-second');
      input.value = speed;
      updateEstimations();
      
      // 시각적 피드백
      e.target.style.transform = 'scale(0.95)';
      setTimeout(() => {
        e.target.style.transform = '';
      }, 100);
    });
  });

  // Messages per second input change - 실시간 업데이트
  const speedInput = document.getElementById('messages-per-second');
  speedInput.addEventListener('input', updateEstimations);
  speedInput.addEventListener('change', updateEstimations);
  speedInput.addEventListener('keyup', updateEstimations);

  // Initial estimation update
  updateEstimations();
});
