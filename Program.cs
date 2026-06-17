using MQTTnet;
using MQTTnet.Protocol;
using System.Buffers;
using System.Text;

try
{
  var mqttClient = new MqttClientFactory().CreateMqttClient();

  mqttClient.ApplicationMessageReceivedAsync += e =>
  {
    var topic = e.ApplicationMessage.Topic;
    var payload = e.ApplicationMessage.Payload.IsEmpty
    ? string.Empty
    : Encoding.UTF8.GetString(e.ApplicationMessage.Payload.ToArray());
    var qos = e.ApplicationMessage.QualityOfServiceLevel;
    var retain = e.ApplicationMessage.Retain;

    Console.WriteLine();
    Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] Nova poruka primljena");
    Console.WriteLine($"Topic  : {topic}");
    Console.WriteLine($"Payload: {payload}");
    Console.WriteLine($"QoS    : {qos}");
    Console.WriteLine($"Retain : {retain}");
    Console.WriteLine(new string('-', 50));
    return Task.CompletedTask;
  };

  var options = new MqttClientOptionsBuilder()
      .WithClientId("visualstudio-client")
      .WithTcpServer("localhost", 1884)
      .WithCleanSession(false)
      .Build();

  await mqttClient.ConnectAsync(options);
  Console.WriteLine("Uspešno povezan na MQTT broker.");
  Console.WriteLine();

  Console.Write("Unesite topic za subscribe: ");
  string? topic = Console.ReadLine();

  if (string.IsNullOrWhiteSpace(topic))
  {
    Console.WriteLine("Topic ne sme biti prazan.");
    return;
  }

  var subscribeOptions = new MqttClientSubscribeOptionsBuilder()
      .WithTopicFilter(f => f.WithTopic(topic).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
      .Build();

  await mqttClient.SubscribeAsync(subscribeOptions);

  Console.WriteLine($"Subscribe-ovan na topic: {topic}");
  Console.WriteLine("Čekam poruke...");
  Console.WriteLine("Pritisnite bilo koji taster za izlaz.");
  Console.WriteLine();

  Console.ReadKey();

  await mqttClient.DisconnectAsync();
  Console.WriteLine();
  Console.WriteLine("Diskonektovan sa brokera.");
}
catch (Exception ex)
{
  Console.WriteLine();
  Console.WriteLine("Greška:");
  Console.WriteLine(ex.Message);

}