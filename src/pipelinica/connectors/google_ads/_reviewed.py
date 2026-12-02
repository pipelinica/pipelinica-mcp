"""What a person reviewed in the whole Google Ads API (docs/mcp.md section 11; security review,
round 3, 2026-11-27): the net under `_surface.classify`. Each review round had found one more
unlisted field or route that spends money, turns something on, redirects clicks or returns
people's data, so the default is the safe side:

- A change (`api_call`) is routine only when its operation is in ROUTINE_OPS, every resource type
  it creates or updates is in ROUTINE_TYPES, and every key it sets, at any depth and in its
  updateMask, is in BENIGN. Anything else is high risk and the user confirms it, so a field or an
  operation nobody has reviewed is confirmed, never waved through. The specific classifiers in
  `_surface` still run on top and give the precise reasons and limits.
- Every non-read operation of the registry is in ROUTINE_OPS or CONFIRMED_OPS (a test checks it),
  so a new operation fails the tests until someone decides which.
- Every answer (`api_read`, and what `api_call` reports back) drops the keys HIDDEN finds, at any
  depth, whatever route asked: secrets, signed or expiring URLs, people's contact data, leads,
  billing and identity verification.

Keep the lists small: add a key or an operation only after reading its reference and deciding it
can't spend, serve, widen targeting, redirect clicks or calls, or share data."""

import re

# Resource types whose create or update can be routine (everything else is confirmed): labels and
# their links, pausing and renaming, negative keywords and negative keyword lists (a shared
# list's criteria have no status, so `classify` confirms adding them, as round 2 decided), ad
# and asset text, a budget's amount (a raise is capped and confirmed by `capped_raise`), and
# things created PAUSED (`classify` confirms any create that can serve without PAUSED, and any
# ENABLED).
ROUTINE_TYPES = frozenset(
    {
        "label",
        "campaignLabel",
        "adGroupLabel",
        "adGroupAdLabel",
        "adGroupCriterionLabel",
        "customerLabel",
        "campaign",
        "adGroup",
        "adGroupAd",
        "ad",
        "adGroupCriterion",
        "campaignCriterion",
        "sharedSet",
        "campaignBudget",
        "assetGroup",
        "asset",
    }
)
# Operations whose calls can be routine (then also by ROUTINE_TYPES and BENIGN): the mutates of
# the types above, googleAds.mutate and a batch job's operations (each operation judged by its
# type; a batch runs only with batchJobs.run, which is confirmed), a video's title and
# description, dismissing a recommendation.
ROUTINE_OPS = frozenset(
    {
        "labels.mutate",
        "campaignLabels.mutate",
        "adGroupLabels.mutate",
        "adGroupAdLabels.mutate",
        "adGroupCriterionLabels.mutate",
        "customerLabels.mutate",
        "campaigns.mutate",
        "adGroups.mutate",
        "adGroupAds.mutate",
        "ads.mutate",
        "adGroupCriteria.mutate",
        "campaignCriteria.mutate",
        "sharedSets.mutate",
        "campaignBudgets.mutate",
        "assetGroups.mutate",
        "assets.mutate",
        "googleAds.mutate",
        "batchJobs.addOperations",
        "recommendations.dismiss",
    }
)
# Every other change of the registry, reviewed: always confirmed by the user. They spend, serve,
# bid, set conversion goals or values, target, upload people's data or conversions, share
# previews, run or promote drafts, experiments and batch jobs, remove, or simply were not judged
# routine (customizers, audiences, keyword plans, asset sets): the safe default.
CONFIRMED_OPS = frozenset(
    """
    AdGroupCriterionCustomizers.mutate CampaignGoalConfigs.mutate CustomerCustomizers.mutate
    Goals.mutate adGroupAds.removeAutomaticallyCreatedAssets adGroupAssetSets.mutate
    adGroupAssets.mutate adGroupBidModifiers.mutate adGroupCustomizers.mutate adParameters.mutate
    assetGenerations.generateImages assetGenerations.generateText assetGroupAssets.mutate
    assetGroupListingGroupFilters.mutate assetGroupSignals.mutate assetSetAssets.mutate
    assetSets.mutate audiences.mutate batchJobs.mutate batchJobs.run
    biddingDataExclusions.mutate biddingSeasonalityAdjustments.mutate biddingStrategies.mutate
    campaignAssetSets.mutate campaignAssets.mutate campaignBidModifiers.mutate
    campaignConversionGoals.mutate campaignCustomizers.mutate campaignDrafts.mutate
    campaignDrafts.promote campaignGroups.mutate campaignSharedSets.mutate
    campaigns.enablePMaxBrandGuidelines conversionActions.mutate conversionCustomVariables.mutate
    conversionGoalCampaignConfigs.mutate conversionValueRuleSets.mutate
    conversionValueRules.mutate customAudiences.mutate customConversionGoals.mutate
    customInterests.mutate customerAssetSets.mutate customerAssets.mutate
    customerBudgetNetworkSettings.mutate customerConversionGoals.mutate
    customerNegativeCriteria.mutate customerSkAdNetworkConversionValueSchemas.mutate
    customers.generateInsightsFinderReport customers.generateShareablePreviews customers.mutate
    customers.removeCampaignAutomaticallyCreatedAsset customers.uploadCallConversions
    customers.uploadClickConversions customers.uploadConversionAdjustments
    customers.uploadUserData customizerAttributes.mutate experimentArms.mutate
    experiments.endExperiment experiments.graduateExperiment experiments.mutate
    experiments.promoteExperiment experiments.scheduleExperiment
    keywordPlanAdGroupKeywords.mutate keywordPlanAdGroups.mutate
    keywordPlanCampaignKeywords.mutate keywordPlanCampaigns.mutate keywordPlans.mutate
    offlineUserDataJobs.addOperations offlineUserDataJobs.create offlineUserDataJobs.run
    operations.cancel operations.delete
    recommendationSubscriptions.mutateRecommendationSubscription recommendations.apply
    remarketingActions.mutate reservations.bookCampaigns sharedCriteria.mutate
    smartCampaignSettings.generatePMaxDraftCampaign smartCampaignSettings.mutate
    userListCustomerTypes.mutate userLists.mutate youTubeVideoUploads.remove
    youTubeVideoUploads.update
    """.split()  # noqa: SIM905 (a list a person reads)
)
# Keys a routine change may set, casefolded (kit.surface.unreviewed compares without case). A
# reference to another object (campaign, adGroup, label, sharedSet...) is still scope-checked
# (`_surface.scope`). Each was read in the v26 reference and can't spend, serve, widen targeting,
# redirect clicks or calls, or share data by itself: a status other than PAUSED has its own
# classifier, and so has a budget amount (a raise is capped and confirmed). `remove` sets no
# field (its value is a resource name); every removal has its own high reason (`_surface.classify`).
# `deliveryMethod` is routine only as STANDARD on a create (owner, 2026-11-28; `classify` makes any
# other value, or an update, high).
_BENIGN = """
    operations operation mutateOperations create update remove updateMask partialFailure
    sequenceToken
    resourceName campaign adGroup adGroupAd adGroupCriterion customer label sharedSet ad
    status name description textLabel backgroundColor type
    keyword text matchType negative
    responsiveSearchAd headlines descriptions path1 path2 pinnedField textAsset
    amountMicros
    deliveryMethod
"""
BENIGN = frozenset(
    {key.casefold() for key in _BENIGN.split()}
    | {f"{kind}Operation".casefold() for kind in ROUTINE_TYPES}
)
# Keys never returned to an AI client, at any depth of any answer: secrets and credentials; a lead
# form's delivery (webhook URL, secret); signed or expiring URLs (files, downloads, call
# recordings, uploads); people's e-mail, phone, names, logins, addresses and hashed identifiers;
# leads (form answers, Local Services leads, their messages and feedback, callers' area codes);
# billing, payments, tax and identity verification. A page token (nextPageToken) stays: it pages,
# it signs nothing. A campaign's paymentMode stays: it is a bidding setting, not billing data.
# One exception, outside this pattern: a query of the account's users keeps their two e-mail
# keys (`_surface._users_answer`, owner 2026-11-27).
HIDDEN = re.compile(
    r"(?i:secret|password|credential|apikey"
    r"|(?:access|refresh|id|developer|auth|bearer|session|oauth)token"
    r"|webhook|deliverymethods"
    r"|(?:file|download|signed|recording|upload|artifact)url"
    r"|email|phone|contactdetails|consumer|firstname|lastname|fullname|givenname|familyname"
    r"|username|login|addressinfo|streetaddress|postaladdress|hashed"
    r"|leadformsubmission|localserviceslead|leadconversation|leadfeedback|callerareacode"
    r"|callercountrycode|billing|payment(?!mode)|invoice|identityverification)"
    r"|^tax|Tax"
)
