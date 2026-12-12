using Reqnroll;

namespace AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;

[Binding]
public static class ContainerTestHooks
{
    [BeforeScenario("container", Order = 0)]
    public static void EnsureContainerTestsEnabled() => ContainerTestGuard.SkipUnlessEnabled();
}
