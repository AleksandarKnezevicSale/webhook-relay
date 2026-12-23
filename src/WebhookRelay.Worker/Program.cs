using WebhookRelay.Worker;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddRelayWorker(builder.Configuration);
builder.Build().Run();
