using RabbitMQ.Client;
using System.Text;

//1-> instanstiate a new connection and make available it preffered host here we are make available in localhost 
var factory = new ConnectionFactory { HostName = "Localhost" };
//after instantialting a connection factorr we need to create a new connection by creating new connection with createConnectionAsync() we are making connection with new rabbitmq broker
using var connection = await factory.CreateConnectionAsync();
//to communicate with the broker instance we need to create a new channel
using var channel = await connection.CreateChannelAsync();

//decalare a queue to send messages
await channel.QueueDeclareAsync(
    queue: "messages", // the name of teh queue
    durable: true, // if the messages in the queue should be last even after the broker or application stops
    exclusive: false,  //if the queue should be eclusive to the connection that uses 
    autoDelete: false, //queue should be deleted if the subsriber unsubsibes
    arguments: null);

// now we are going to send some messages
for (int i = 0; i <= 10; i++) {
    string message = $"{DateTime.UtcNow}-{Guid.NewGuid()}";
    //convert it into bytes because The message is converted into bytes because RabbitMQ sends and receives raw binary data, not .NET strings or objects.
    byte[] body = Encoding.UTF8.GetBytes(message);

    // we can now use the channel instance to do the basic publish
    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: "messages", //we are routing the publish to the queue that we earlier make
        mandatory: true, // to push mandatorily use this queue named messages
        basicProperties: new BasicProperties { Persistent = true },
        body: body); // what data or what messages need to sent 
     
    Console.WriteLine(message);
    await Task.Delay(2000);
}