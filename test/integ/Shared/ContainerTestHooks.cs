using Reqnroll;

namespace AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;

[Binding]
internal static class ContainerTestHooks
{
    [BeforeScenario("container", Order = 0)]
    public static void EnsureContainerTestsEnabled() => ContainerTestGuard.SkipUnlessEnabled();
}
