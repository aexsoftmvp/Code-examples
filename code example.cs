public class ImportantEntityPublishTaskProcessingService : TaskProcessingServiceBase<ImportantEntityPublishTask>
    {
        private readonly ISqlRepository<ImportantEntity, int> _ImportantEntityRepository;
        private readonly Func<IDbContextBatchOperationsProvider> _batchOperationsProviderFactory;
        private readonly CloneSomethingImportantService1 _CloneSomethingImportantService1;
        private readonly CloneSomethingImportantService2 _CloneSomethingImportantService2;
        private readonly CloneSomethingImportantService3 _CloneSomethingImportantService3;

        public ImportantEntityPublishTaskProcessingService(
            TaskQueueService<ImportantEntityPublishTask> taskQueueService,
            ISqlRepository<ImportantEntity, int> ImportantEntityRepository,
            Func<IDbContextBatchOperationsProvider> batchOperationsProviderFactory,
            CloneSomethingImportantService1 CloneSomethingImportantService1,
            CloneSomethingImportantService2 CloneSomethingImportantService2,
            CloneSomethingImportantService3 CloneSomethingImportantService3) : base(
            taskQueueService)
        {
            _ImportantEntityRepository = ImportantEntityRepository;
            _batchOperationsProviderFactory = batchOperationsProviderFactory;
           
            _CloneSomethingImportantService1 = CloneSomethingImportantService1;
            _CloneSomethingImportantService2 = CloneSomethingImportantService2;
            _CloneSomethingImportantService3 = CloneSomethingImportantService3;
        }

        public void Queue(int ImportantEntityID)
        {
            var task = new ImportantEntityPublishTask()
            {
                ImportantEntityID = ImportantEntityID
            };

            Queue(task);
        }

        protected override bool Action(ImportantEntityPublishTask task, Func<bool> shouldStop = null)
        {
            throw new NotImplementedException();
        }

        protected override async Task<bool> ActionAsync(ImportantEntityPublishTask task, CancellationToken ct)
        {
            bool result = false;

            await UnitOfWorkHelper.ExecuteAsync(async () =>
            {
                result = await ActionAsyncImpl(task, ct);
            },
            bubbleException: true);

            return result && !ct.IsCancellationRequested;
        }

        private async Task<bool> ActionAsyncImpl(ImportantEntityPublishTask task, CancellationToken ct)
        {
            var result = true;

            var clonedFromImportantEntityID = _ImportantEntityRepository.FirstOrDefault(c => c.ID == task.ImportantEntityID)?.ClonedFromImportantEntityID;
            if (clonedFromImportantEntityID is null)
            {
                return false;
            }

            result &= await ExecuteWithExclusiveContextAsync(ct, async (context) =>
            {
                var from = await context.Set<ImportantEntity>()
                    .Include(x => x.ImportantEntityLiveStreamConfiguration)
                    .SingleAsync(x => x.ID == clonedFromImportantEntityID.Value);

                var to = await context.Set<ImportantEntity>()
                    .SingleAsync(x => x.ID == task.ImportantEntityID);

                CloneSomethingImportant1(from, to);

                return true;
            });

            result &= await CloneSomethingImportant2(clonedFromImportantEntityID.Value, task.ImportantEntityID, ct);
            result &= await CloneSomethingImportant3(clonedFromImportantEntityID.Value, task.ImportantEntityID, ct);
            result &= await CloneSomethingImportant4(clonedFromImportantEntityID.Value, task.ImportantEntityID, ct);
            result &= await CloneSomethingImportant5(clonedFromImportantEntityID.Value, task.ImportantEntityID, ct);
            result &= await CloneSomethingImportant6(clonedFromImportantEntityID.Value, task.ImportantEntityID, ct);

            return result;
        }

        protected override void Log(ImportantEntityPublishTask task, Exception e)
        {
            LogHelper.Error($"ImportantEntityPublishTaskProcessingService.Process failed. ImportantEntityID: {task.ImportantEntityID}", e);
        }

        protected override Expression<Func<ImportantEntityPublishTask, bool>> GetExpression(ImportantEntityPublishTask task)
        {
            return x => x.ID == task.ImportantEntityID;
        }

        private async Task<bool> CloneSomethingImportant6(int fromImportantEntityID, int toImportantEntityID, CancellationToken ct)
        {
            return await ExecuteForBatchWithExclusiveContextAsync(100, ct, async (context, skip, batchSize) =>
            {
                return await CloneImportantMembersBatchAsync(context, skip, batchSize, fromImportantEntityID, toImportantEntityID, ct);
            });
        }

        private async Task<(bool result, bool shouldContinue)> CloneImportantMembersBatchAsync(
            DbContextBase context,
            int skip,
            int batchSize,
            int fromImportantEntityID,
            int toImportantEntityID,
            CancellationToken ct)
        {
            var from = await context.Set<ImportantEntity>()
                .Include(x => x.PeerToPeerConfiguration)
                .SingleAsync(x => x.ID == fromImportantEntityID);

            if (from.PeerToPeerConfiguration == null || !from.PeerToPeerConfiguration.AreImportantMembersEnabled)
            {
                return (true, false);
            }

            var to = await context.Set<ImportantEntity>()
                .SingleAsync(x => x.ID == toImportantEntityID);

            var members = await context
                .Set<ImportantMember>()
                .Where(c => c.ImportantEntityID == from.ID
                            && c.StatusID == ImportantMemberStatusCode.Completed
                            && (c.IsImported
                                || c.ImportantMemberRegistrationUsageID == null 
                                || c.ImportantMemberRegistrationUsage.ContributionID == null))
                .OrderBy(t => t.ID)
                .Skip(skip)
                .Take(batchSize)
                .ToListAsync();

            if (!members.Any())
            {
                return (true, false);
            }

            foreach (var member in members)
            {
                if (ct.IsCancellationRequested)
                {
                    return (false, false);
                }

                _CloneSomethingImportantService2.CloneImportantMember(context, to, member);
            }

            return (true, true);
        }

        private async Task<bool> CloneSomethingImportant5(int fromImportantEntityID, int toImportantEntityID, CancellationToken ct)
        {
            return await ExecuteForBatchWithExclusiveContextAsync(20, ct, async (context, skip, batchSize) =>
            {
                return await CloneTeamsBatchAsync(context, skip, batchSize, fromImportantEntityID, toImportantEntityID, ct);
            });
        }

        private async Task<(bool result, bool shouldContinue)> CloneTeamsBatchAsync(
            DbContextBase context,
            int skip,
            int batchSize,
            int fromImportantEntityID,
            int toImportantEntityID,
            CancellationToken ct)
        {
            var from = await context.Set<ImportantEntity>()
                .Include(x => x.PeerToPeerConfiguration)
                .SingleAsync(x => x.ID == fromImportantEntityID);

            if (from.PeerToPeerConfiguration == null || !from.PeerToPeerConfiguration.AreTeamsEnabled)
            {
                return (true, false);
            }

            var to = await context.Set<ImportantEntity>()
                .SingleAsync(x => x.ID == toImportantEntityID);

            var teams = await context.Set<Team>()
                .Where(x => 
                    x.ImportantEntityID == fromImportantEntityID &&
                    x.StatusID == TeamStatusCode.Completed &&
                    (x.IsImported || x.TeamRegistrationUsageID == null || x.TeamRegistrationUsage.ContributionID == null)
                )
                .OrderBy(x => x.ID)
                .Skip(skip)
                .Take(batchSize)
                .ToListAsync();

            if (!teams.Any())
            {
                return (true, false);
            }

            foreach (var team in teams)
            {
                if (ct.IsCancellationRequested)
                {
                    return (false, false);
                }

                _CloneSomethingImportantService3.CloneTeam(context, to, team);
            }

            return (true, true);
        }

        private async Task<bool> CloneSomethingImportant4(int fromImportantEntityID, int toImportantEntityID, CancellationToken ct)
        {
            return await ExecuteForBatchWithExclusiveContextAsync(512, ct, async (context, skip, batchSize) =>
            {
                return await CloneSubscriptionsBatchAsync(context, skip, batchSize, fromImportantEntityID, toImportantEntityID, ct);
            });
        }

        private async Task<(bool result, bool shouldContinue)> CloneSubscriptionsBatchAsync(
            DbContextBase context,
            int skip,
            int batchSize,
            int fromImportantEntityID,
            int toImportantEntityID,
            CancellationToken ct)
        {
            var subscriptions = await context.Set<ImportantEntitySubscription>()
                .Where(x => x.ImportantEntityID == fromImportantEntityID)
                .OrderBy(x => x.UserID)
                .Skip(skip)
                .Take(batchSize)
                .ToListAsync();

            if (!subscriptions.Any())
            {
                return (true, false);
            }

            foreach (var subscription in subscriptions)
            {
                if (ct.IsCancellationRequested)
                {
                    return (false, false);
                }

                subscription.UnsubscribeKey = Guid.NewGuid();
                subscription.ImportantEntityID = toImportantEntityID;
                context.Set<ImportantEntitySubscription>().Add(subscription);
            }

            return (true, true);
        }

        private async Task<bool> CloneSomethingImportant3(int fromImportantEntityID, int toImportantEntityID, CancellationToken ct)
        {
            return await ExecuteForBatchWithExclusiveContextAsync(512, ct, async (context, skip, batchSize) =>
            {
                return await ClonePromoCodesBatchAsync(context, skip, batchSize, fromImportantEntityID, toImportantEntityID, ct);
            });
        }

        private async Task<(bool result, bool shouldContinue)> ClonePromoCodesBatchAsync(
            DbContextBase context,
            int skip,
            int batchSize,
            int fromImportantEntityID,
            int toImportantEntityID,
            CancellationToken ct)
        {
            var promocodes = await context.Set<DonorPromoCode>()
                .Where(x => x.ImportantEntityID == fromImportantEntityID)
                .OrderBy(x => x.ID)
                .Skip(skip)
                .Take(batchSize)
                .ToListAsync();

            if (!promocodes.Any())
            {
                return (true, false);
            }

            // TODO maybe there we should get 'from' instead of 'to'?
            var to = await context.Set<ImportantEntity>()
                .Include(x => x.Items)
                .Include(x => x.Rewards)
                .Include(x => x.RafflePrizes)
                .Include(x => x.Tickets)
                .Include(x => x.PeerToPeerConfiguration)
                .Include(x => x.PeerToPeerConfiguration.TeamRegistrationTypes)
                .Include(x => x.PeerToPeerConfiguration.ImportantMemberRegistrationTypes)
                .SingleAsync(x => x.ID == toImportantEntityID);

            foreach (var promocode in promocodes)
            {
                if (ct.IsCancellationRequested)
                {
                    return (false, false);
                }

                _CloneSomethingImportantService1.ClonePromoCode(context, to, promocode);
            }

            return (true, true);
        }

        private async Task<bool> CloneSomethingImportant2(int fromImportantEntityID, int toImportantEntityID, CancellationToken ct)
        {
            return await ExecuteForBatchWithExclusiveContextAsync(512, ct, async (context, skip, batchSize) =>
            {
                return await CloneUpdatesBatchAsync(context, skip, batchSize, fromImportantEntityID, toImportantEntityID, ct);
            });
        }

        private async Task<(bool result, bool shouldContinue)> CloneUpdatesBatchAsync(
            DbContextBase context,
            int skip,
            int batchSize,
            int fromImportantEntityID,
            int toImportantEntityID,
            CancellationToken ct)
        {
            var updates = await context.Set<Update>()
               .Where(x => x.ImportantEntityID == fromImportantEntityID)
               .OrderBy(x => x.ID)
               .Skip(skip)
               .Take(batchSize)
               .ToListAsync();

            if (!updates.Any())
            {
                return (true, false);
            }

            var to = await context.Set<ImportantEntity>()
                .SingleAsync(x => x.ID == toImportantEntityID);

            foreach (var update in updates)
            {
                if (ct.IsCancellationRequested)
                {
                    return (false, false);
                }

                context.Set<Update>().Add(update);
                to.Updates.Add(update);
            }

            return (true, true);
        }

      

        private void CloneSomethingImportant1(ImportantEntity from, ImportantEntity to)
        {
            if (from.ImportantEntityLiveStreamConfiguration != null)
            {
                to.ImportantEntityLiveStreamConfiguration.StreamStartDate = from.ImportantEntityLiveStreamConfiguration.StreamStartDate;
                to.ImportantEntityLiveStreamConfiguration.LiveStreamingEndDate = from.ImportantEntityLiveStreamConfiguration.LiveStreamingEndDate;
                to.ImportantEntityLiveStreamConfiguration.IntrovokeEventId = from.ImportantEntityLiveStreamConfiguration.IntrovokeEventId;
                to.ImportantEntityLiveStreamConfiguration.Tokens = from.ImportantEntityLiveStreamConfiguration.Tokens;
            }
        }


        private async Task<bool> ExecuteForBatchWithExclusiveContextAsync(
            int batchSize,
            CancellationToken ct,
            Func<DbContextBase, int, int, Task<(bool, bool)>> batchRoutineAsync)
        {
            if (ct.IsCancellationRequested)
            {
                return false;
            }

            var result = true;
            int position = 0;
            var shouldContinue = true;

            using (var provider = _batchOperationsProviderFactory())
            {
                provider.UseExclusiveDbContext = true;

                while (shouldContinue)
                {
                    if (ct.IsCancellationRequested)
                    {
                        return false;
                    }

                    await provider.ExecuteAsync(async (context) =>
                    {
                        var skip = position * batchSize;
                        (result, shouldContinue) = await batchRoutineAsync(context, skip, batchSize);
                        position++;
                    }, batchSize: 1);
                }
            }

            return result;
        }
        private async Task<bool> ExecuteWithExclusiveContextAsync(
            CancellationToken ct,
            Func<DbContextBase, Task<bool>> routineAsync)
        {
            if (ct.IsCancellationRequested)
            {
                return false;
            }

            var result = true;

            using (var provider = _batchOperationsProviderFactory())
            {
                provider.UseExclusiveDbContext = true;

                await provider.ExecuteAsync(async (context) =>
                {
                    result = await routineAsync(context);
                }, batchSize: 1);
            }

            return result;
        }

       
    }