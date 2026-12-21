using Azure.Messaging.ServiceBus;
using Producer;

var builder = Host.CreateApplicationBuilder(args);
builder.AddConnections();
builder.Services.AddSingleton(sp => sp.GetRequiredService<ServiceBusClient>()
    .CreateSender(builder.Configuration["ServiceBus:Topic"]));
builder.Services.AddHostedService<Worker>();

await builder.Build().RunAsync();
