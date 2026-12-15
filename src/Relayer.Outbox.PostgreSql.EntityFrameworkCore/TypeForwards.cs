using System.Runtime.CompilerServices;
using Relayer.Outbox.EntityFrameworkCore;

// Applications compiled against earlier versions reference this type in the PostgreSQL package.
[assembly: TypeForwardedTo(typeof(DbContextOutboxExtensions))]
