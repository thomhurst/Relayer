namespace Relayer.Sagas.EntityFrameworkCore;

// Marks state whose database cannot generate a version. The save increases its 64-bit integer Version by one.
internal interface IIncrementedSagaVersion;
