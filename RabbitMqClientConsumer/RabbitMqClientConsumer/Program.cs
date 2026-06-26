using RabbitMQ.Client;
using RabbitMQ.Client.Events;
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
    exclusive: false,  //if the queue should be eclusive to the connection that uses. ie multiple connections cannot access
    autoDelete: false, //queue should be deleted if the subsriber unsubsibes
    arguments: null);

// upto this step same as the producer


Console.WriteLine("waiting for messages...");

//define new consumer using the channel
//AsyncEventingBasicConsumer is a class from the RabbitMQ.Client.
//It is a message listener that:
//subscribes to a queue
//waits for messages
//triggers an event when a message arrives
//It works with async event handlers, which is why it is called AsyncEventing.
var consumer = new AsyncEventingBasicConsumer(channel);

// next we need to receive the message when receiving the message an event in here "ReceivedAsync" will be fired or invoked so we should use the delegate
// 1-> we need to receive the message
// 2-> then message will be in byte form so we need to convert in into original data format like string, int etc
consumer.ReceivedAsync += async (sender, EventArgs) =>
{
    byte[] body = EventArgs.Body.ToArray();
    string message = Encoding.UTF8.GetString(body);

    Console.WriteLine($"the message received from the producer is - {message}");

    // now we need to subscribe to the message to remove it from the queue
    // Since the event system passes it as a generic object, we cast it back to its real type: (AsyncEventingBasicConsumer)sender  now we get access to the properties like channel BasicAckAsync sends an ACK (acknowledgement) to RabbitMQ. eventArgs.DeliveryTag Each message delivered by RabbitMQ has a unique ID called a delivery tag. So this tells RabbitMQ which message we are acknowledging. multiple: false This parameter controls how many messages are acknowledged. if multiple: true then it will acknowledge trhe messsages previoulsy not acknowledged
    await ((AsyncEventingBasicConsumer)sender).Channel.BasicAckAsync(EventArgs.DeliveryTag, multiple: false);
};

// to register the consumer with the queue  here autoAct false because to acknowledge the message manually ie the methods like BasicAckAsync is used 
await channel.BasicConsumeAsync("messages", autoAck: false, consumer);

// for console to not stop before starting the appliction
Console.ReadLine();