using Microsoft.EntityFrameworkCore;
using WebhookRelay.Core.Domain;

namespace WebhookRelay.Core.Persistence;

public sealed class RelayDbContext(DbContextOptions<RelayDbContext> options) : DbContext(options)
{
    public DbSet<Subscription> Subscriptions => Set<Subscription>();
    public DbSet<Event> Events => Set<Event>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<Delivery> Deliveries => Set<Delivery>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Subscription>(e =>
        {
            e.ToTable("subscriptions");
            e.Property(x => x.Url).HasMaxLength(2048);
            e.Property(x => x.Secret).HasMaxLength(128);
        });

        b.Entity<Event>(e =>
        {
            e.ToTable("events");
            e.Property(x => x.Type).HasMaxLength(200);
            e.Property(x => x.Payload).HasColumnType("jsonb");
            e.Property(x => x.IdempotencyKey).HasMaxLength(200);
            e.HasIndex(x => x.IdempotencyKey).IsUnique();
        });

        b.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox_messages");
            e.Property(x => x.Type).HasMaxLength(200);
            e.Property(x => x.TraceParent).HasMaxLength(64);
            // The publisher only ever looks for unpublished rows, oldest first: a partial index keeps that query cheap
            // no matter how many published rows pile up.
            e.HasIndex(x => x.CreatedAt).HasFilter("\"PublishedAt\" IS NULL");
        });

        b.Entity<Delivery>(e =>
        {
            e.ToTable("deliveries");
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(20);
            e.HasIndex(x => new { x.EventId, x.SubscriptionId }).IsUnique();
        });
    }
}
