namespace Relayer.Tests;

public class MessageFeaturesTests
{
    [Test]
    public async Task Get_returns_null_when_feature_is_missing()
    {
        var features = new MessageFeatures();

        await Assert.That(features.Get<FeatureA>()).IsNull();
    }

    [Test]
    public async Task Set_then_Get_returns_the_same_instance()
    {
        var features = new MessageFeatures();
        var feature = new FeatureA();

        features.Set(feature);

        await Assert.That(features.Get<FeatureA>()).IsSameReferenceAs(feature);
    }

    [Test]
    public async Task Set_replaces_an_existing_feature_of_the_same_type()
    {
        var features = new MessageFeatures();
        var replacement = new FeatureA();

        features.Set(new FeatureA());
        features.Set(replacement);

        await Assert.That(features.Get<FeatureA>()).IsSameReferenceAs(replacement);
    }

    [Test]
    public async Task Set_rejects_a_null_replacement_and_preserves_the_registered_feature()
    {
        var features = new MessageFeatures();
        var original = new FeatureA();
        features.Set<IFeature>(original);

        var error = await Assert.That(() => features.Set<IFeature>(null!))
            .Throws<ArgumentNullException>();

        await Assert.That(error!.ParamName).IsEqualTo("instance");
        await Assert.That(features.GetRequired<IFeature>()).IsSameReferenceAs(original);
    }

    [Test]
    public async Task Replacing_an_interface_feature_preserves_the_concrete_registration()
    {
        var features = new MessageFeatures();
        var original = new FeatureA();
        var replacement = new FeatureB();

        features.Set<IFeature>(original);

        await Assert.That(features.GetRequired<IFeature>()).IsSameReferenceAs(original);
        await Assert.That(features.Get<FeatureA>()).IsNull();

        features.Set(original);
        features.Set<IFeature>(replacement);

        await Assert.That(features.GetRequired<IFeature>()).IsSameReferenceAs(replacement);
        await Assert.That(features.GetRequired<FeatureA>()).IsSameReferenceAs(original);
    }

    [Test]
    public async Task Reusing_after_Clear_keeps_the_old_concrete_registration_absent()
    {
        var features = new MessageFeatures();
        var original = new FeatureA();
        var replacement = new FeatureB();
        features.Set<IFeature>(original);
        features.Set(original);

        features.Clear();
        features.Set<IFeature>(replacement);

        await Assert.That(features.GetRequired<IFeature>()).IsSameReferenceAs(replacement);
        await Assert.That(features.Get<FeatureA>()).IsNull();
    }

    [Test]
    public async Task Grows_beyond_initial_capacity()
    {
        var features = new MessageFeatures();
        var b = new FeatureB();

        features.Set(new FeatureA());
        features.Set(b);
        features.Set(new FeatureC());
        features.Set(new FeatureD());
        features.Set(new FeatureE());

        await Assert.That(features.Get<FeatureB>()).IsSameReferenceAs(b);
        await Assert.That(features.Get<FeatureE>()).IsNotNull();
    }

    [Test]
    public async Task GetRequired_throws_a_descriptive_error_when_missing()
    {
        var features = new MessageFeatures();

        await Assert.That(() => features.GetRequired<FeatureA>())
            .Throws<InvalidOperationException>()
            .WithMessageContaining(nameof(FeatureA));
    }

    [Test]
    public async Task Clear_removes_all_features()
    {
        var features = new MessageFeatures();
        features.Set(new FeatureA());

        features.Clear();

        await Assert.That(features.Get<FeatureA>()).IsNull();
    }

    [Test]
    public async Task Reset_restores_pinned_features_and_removes_the_rest()
    {
        var features = new MessageFeatures();
        var first = new FeatureA();
        var second = new FeatureB();
        features.Set(first);
        features.Set(second);
        features.Pin();

        features.Set(new FeatureB());
        features.Set(new FeatureC());
        features.Reset();

        await Assert.That(features.Get<FeatureA>()).IsSameReferenceAs(first);
        await Assert.That(features.Get<FeatureB>()).IsSameReferenceAs(second);
        await Assert.That(features.Get<FeatureC>()).IsNull();
    }

    [Test]
    public async Task Clear_removes_pinned_features_until_Reset()
    {
        var features = new MessageFeatures();
        var pinned = new FeatureA();
        features.Set(pinned);
        features.Set(new FeatureB());
        features.Pin();

        features.Clear();
        // The same instance under another type must not pass for the pinned registration.
        features.Set<IFeature>(pinned);
        var duringHandler = features.Get<FeatureA>();
        features.Reset();

        await Assert.That(duringHandler).IsNull();
        await Assert.That(features.Get<FeatureA>()).IsSameReferenceAs(pinned);
        await Assert.That(features.Get<FeatureB>()).IsNotNull();
        await Assert.That(features.Get<IFeature>()).IsNull();
    }

    private interface IFeature
    {
    }

    private sealed class FeatureA : IFeature;

    private sealed class FeatureB : IFeature;

    private sealed class FeatureC;

    private sealed class FeatureD;

    private sealed class FeatureE;
}
