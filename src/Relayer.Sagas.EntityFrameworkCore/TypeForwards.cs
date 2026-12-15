using System.Runtime.CompilerServices;
using Relayer.Sagas.EntityFrameworkCore;

// Applications compiled against earlier versions reference this type in the PostgreSQL package.
[assembly: TypeForwardedTo(typeof(EntityFrameworkCoreSaga<,,>))]
