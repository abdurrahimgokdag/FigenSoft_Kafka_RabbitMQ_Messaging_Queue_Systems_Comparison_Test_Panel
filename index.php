<!-- Kafka & RabbitMQ Test Paneli Frontend (Güncel) -->
<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Kafka ve RabbitMQ Test Paneli</title>
<link rel="stylesheet" href="style.css">
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
</head>
<body>

<header>
  Kafka & RabbitMQ Test Paneli
</header>

<main>
  <form id="combined-form">
    <div class="form-container">
      <!-- Kafka Panel -->
      <section class="panel" id="kafka-panel">
        <h2>Kafka</h2>
        <label for="kafka-topic">Topic İsmi</label>
        <input type="text" id="kafka-topic" name="topic" placeholder="örn: my_topic" required />

        <label for="kafka-partitions">Partition Sayısı</label>
        <input type="number" id="kafka-partitions" name="partitions" min="1" value="1" required />

        <label for="kafka-consumer-groups">Consumer Group Sayısı</label>
        <input type="number" id="kafka-consumer-groups" name="consumer_groups" min="1" value="1" required />

        <label for="kafka-consumers-per-group">Consumer Sayısı / Grup</label>
        <input type="number" id="kafka-consumers-per-group" name="consumers_per_group" min="1" value="1" required />

        <label for="kafka-total-messages">Mesaj Sayısı</label>
        <input type="number" id="kafka-total-messages" name="kafka_message_count" min="1" value="1" required />

        <label for="kafka-message-size">Mesaj Boyutu (byte)</label>
        <input type="number" id="kafka-message-size" name="message_size" min="1" value="100" required />
      </section>

      <!-- RabbitMQ Panel -->
      <section class="panel" id="rabbitmq-panel">
        <h2>RabbitMQ</h2>
        <label>Exchange</label>
        <input type="text" name="exchange" value="test_exchange" required>

        <label>Exchange Type</label>
        <select name="exchange_type" required>
          <option value="direct">Direct</option>
          <option value="fanout">Fanout</option>
          <option value="topic">Topic</option>
        </select>

        <label>Base Queue Name</label>
        <input type="text" name="queue_name" value="test_queue" required>

        <label>Routing Key</label>
        <input type="text" name="routing_key" placeholder="örn: logs.info veya sports.#">

        <label>Consumer Sayısı</label>
        <input type="number" name="consumer_count" min="1" value="1" required>

        <label>Mesaj Sayısı</label>
        <input type="number" name="rabbitmq_message_count" min="1" value="10" required>

        <label>Mesaj Boyutu (byte)</label>
        <input type="number" name="rabbitmq_message_size" min="1" value="100" required>

        <label><input type="checkbox" name="cleanup" checked> Queue'ları test sonrası sil</label>
      </section>

      <!-- Submit Butonu -->
      <div class="submit-wrapper">
        <button type="submit" id="start-test">Testi Başlat</button> 
      </div>
    </div>
  </form>

  <!-- Tek output kutusu -->
  <div class="output-box" id="combined-output"></div>
</main>

<script>
document.getElementById("combined-form").addEventListener("submit", async function(e) {
  e.preventDefault();

  const output = document.getElementById("combined-output");
  output.innerHTML = "<p>Test başlatıldı...</p>";

  // Kafka verileri
  const kafkaData = {
    topic: document.getElementById("kafka-topic").value,
    partitions: parseInt(document.getElementById("kafka-partitions").value),
    consumer_groups: parseInt(document.getElementById("kafka-consumer-groups").value),
    consumers_per_group: parseInt(document.getElementById("kafka-consumers-per-group").value),
    total_messages: parseInt(document.getElementById("kafka-total-messages").value),
    message_size: parseInt(document.getElementById("kafka-message-size").value)
  };

  // RabbitMQ verileri
  const rabbitData = {
    exchange: document.querySelector("input[name='exchange']").value,
    exchange_type: document.querySelector("select[name='exchange_type']").value,
    queue_name: document.querySelector("input[name='queue_name']").value,
    routing_key: document.querySelector("input[name='routing_key']").value,
    total_messages: parseInt(document.querySelector("input[name='rabbitmq_message_count']").value),
    consumer_count: parseInt(document.querySelector("input[name='consumer_count']").value),
    cleanup: document.querySelector("input[name='cleanup']").checked,
    message_size: parseInt(document.querySelector("input[name='rabbitmq_message_size']").value)
  };

  try {
    const [kafkaResponse, rabbitResponse] = await Promise.all([
      fetch("http://127.0.0.1:5003/api/kafka/send", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(kafkaData)
      }).then(res => res.json()),
      fetch("http://127.0.0.1:5003/api/rabbitmq/send", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(rabbitData)
      }).then(res => res.json())
    ]);

    // Kafka ve RabbitMQ sonuçları HTML
    let kafkaHtml = "<div class='output-section kafka-output'><h3>Kafka Sonuçları</h3>";
    if (!kafkaResponse.error) {
      kafkaHtml += `<table>
        <tr><th>Topic</th><td>${kafkaResponse.topic}</td></tr>
        <tr><th>Partition Sayısı</th><td>${kafkaResponse.partitions}</td></tr>
        <tr><th>Consumer Group Sayısı</th><td>${kafkaResponse.consumer_groups}</td></tr>
        <tr><th>Consumer / Grup</th><td>${kafkaResponse.consumers_per_group}</td></tr>
        <tr><th>Yayınlanan Mesaj</th><td>${kafkaResponse.total_messages_published}</td></tr>
        <tr><th>Tüketilen Mesaj</th><td>${kafkaResponse.total_messages_consumed}</td></tr>
        <tr><th>Mesaj Boyutu</th><td>${kafkaResponse.message_size} byte</td></tr>
        <tr><th>Süre (sn)</th><td>${kafkaResponse.duration_seconds}</td></tr>
        <tr><th>Throughput</th><td>${kafkaResponse.throughput_msg_sec} msg/sec (${kafkaResponse.throughput_bytes_sec} B/sec)</td></tr>
        <tr><th>Latency Average</th><td>${kafkaResponse.latency_avg_ms} ms</td></tr>
      </table>`;
    }
    kafkaHtml += "</div>";

    let rabbitHtml = "<div class='output-section rabbitmq-output'><h3>RabbitMQ Sonuçları</h3>";
    if (!rabbitResponse.error) {
      rabbitHtml += `<table>
        <tr><th>Exchange</th><td>${rabbitResponse.exchange}</td></tr>
        <tr><th>Exchange Type</th><td>${rabbitResponse.exchange_type}</td></tr>
        <tr><th>Consumer Count</th><td>${rabbitResponse.consumer_count}</td></tr>
        <tr><th>Yayınlanan Mesaj</th><td>${rabbitResponse.total_messages_published}</td></tr>
        <tr><th>Tüketilen Mesaj</th><td>${rabbitResponse.total_messages_consumed}</td></tr>
        <tr><th>Mesaj Boyutu</th><td>${rabbitResponse.message_size} byte</td></tr>
        <tr><th>Süre (sn)</th><td>${rabbitResponse.duration_seconds}</td></tr>
        <tr><th>Throughput</th><td>${rabbitResponse.throughput_msg_sec} msg/sec (${rabbitResponse.throughput_bytes_sec} B/sec)</td></tr>
      </table>`;
    }
    rabbitHtml += "</div>";

    // Output
    output.innerHTML = kafkaHtml + rabbitHtml + `
      <h3>Performans Grafikleri</h3>
      <canvas id="throughput-chart" width="600" height="300"></canvas>
      <canvas id="consumer-chart" width="600" height="300" style="margin-top:30px;"></canvas>
    `;

    // ----- Throughput Grafiği -----
    const throughputCtx = document.getElementById('throughput-chart').getContext('2d');
    new Chart(throughputCtx, {
      type: 'bar',
      data: {
        labels: ['Kafka', 'RabbitMQ'],
        datasets: [{
          label: 'Throughput (msg/sec)',
          data: [parseFloat(kafkaResponse.throughput_msg_sec), parseFloat(rabbitResponse.throughput_msg_sec)],
          backgroundColor: ['#7da6f8', '#f5a142']
        }]
      },
      options: {
        responsive: true,
        plugins: { legend: { display: false }, title: { display: true, text: 'Kafka vs RabbitMQ Throughput' } },
        scales: { y: { beginAtZero: true } }
      }
    });

    // ----- Consumer Bazlı Mesaj Tüketimi -----
    const kafkaConsumerLabels = kafkaResponse.consumer_details.map(c => c.consumerId);
    const kafkaConsumerData = kafkaResponse.consumer_details.map(c => c.count);
    const rabbitConsumerLabels = rabbitResponse.consumer_details.map(c => c.consumerId);
    const rabbitConsumerData = rabbitResponse.consumer_details.map(c => c.count);

    const consumerCtx = document.getElementById('consumer-chart').getContext('2d');
    new Chart(consumerCtx, {
      type: 'bar',
      data: {
        labels: [...kafkaConsumerLabels, ...rabbitConsumerLabels],
        datasets: [
          {
            label: 'Kafka',
            data: kafkaConsumerData.concat(Array(rabbitConsumerData.length).fill(0)),
            backgroundColor: '#7da6f8'
          },
          {
            label: 'RabbitMQ',
            data: Array(kafkaConsumerData.length).fill(0).concat(rabbitConsumerData),
            backgroundColor: '#f5a142'
          }
        ]
      },
      options: {
        responsive: true,
        plugins: { title: { display: true, text: 'Consumer Bazlı Mesaj Tüketimi' } },
        scales: { y: { beginAtZero: true }, x: { stacked: true }, y: { stacked: false } }
      }
    });

  } catch (err) {
    output.innerHTML = "<p>❌ Bir hata oluştu: " + err.message + "</p>";
  }
});
</script>
</body>
</html>
