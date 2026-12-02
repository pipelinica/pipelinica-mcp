"""The reviewed lists under Facebook Ads' whole API (docs/mcp.md, section 11; security review, round
3, 2026-11-27: every round found one more unlisted spelling, field or route that spends money,
turns something on, redirects clicks or returns data, so what is not on a reviewed list is high
risk or not answered, never waved through).

- Changes: a create, update, delete or other call is normal only when its operation is on
  `ROUTINE`, every key it sets (at any depth) is on `BENIGN`, and no classifier in `_api` fires.
  Anything else is high risk: the AI client must ask the person first. Every operation of the
  registry that changes something is on `ROUTINE` or `NOT_ROUTINE` (a test checks it), so a new
  one is reviewed before anyone counts on it; at run time an operation on neither is high.
- Reads: what each read answers is the SDK class `ITEM_CLASS` names. A class the registry
  describes (`DESCRIBED`) is judged against the registry's fields; any other only against its
  reviewed allow-list `ITEM_FIELDS` (plain fields, no expansions). Every read sends explicit
  fields, never Graph's defaults.
- Answers: every key `HIDDEN` finds is left out at any depth (secrets, signed or expiring links,
  people, billing), every text `SIGNED_TEXT` finds too (except a preview read's `body` that is
  exactly Meta's preview iframe, `_api._PREVIEW_BODY`), activity-log rows whose event type is
  not on `ACTIVITY_SHOWN` are dropped, and the classes on `ANSWER_ONLY` keep only those keys."""

import re


def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


# Operations whose calls cannot spend, serve, redirect clicks or share by themselves, and why.
# Each is still high when a classifier fires (a status set to ACTIVE, a budget raised, a new
# end date, a creative or link changed) or a key outside BENIGN is set.
ROUTINE: dict[str, str] = {
    "account.adlabels.create": "a label only groups objects",
    "campaign.adlabels.create": "a label only groups objects",
    "adset.adlabels.create": "a label only groups objects",
    "ad.adlabels.create": "a label only groups objects",
    "adcreative.adlabels.create": "a label only groups objects",
    "campaign.update": "a rename, a pause or a lower budget; the rest is judged per field",
    "adset.update": "a rename, a pause or a lower budget; the rest is judged per field",
    "ad.update": "a rename or a pause; a new creative or link is judged per field",
    "adcreative.update": "Graph changes only a creative's name, status and labels",
    "customaudience.update": "a rename; who is in the audience is judged per field",
    "customconversion.update": "a rename",
    "adrule.update": "a rename or a pause; a rule that is or will be enabled is judged",
    "account.campaigns.create": "created paused it can't serve; not paused is high",
    "account.adsets.create": "created paused it can't serve; not paused is high",
    "account.ads.create": "created paused it can't serve; not paused is high",
    "campaign.copies.create": "copied paused it can't serve; not paused is high",
    "adset.copies.create": "copied paused it can't serve; not paused is high",
    "ad.copies.create": "copied paused it can't serve; not paused is high",
    "account.adrules_library.create": "created disabled it acts on nothing; enabled is high",
    "account.customaudiences.create": "an audience spends nothing; its rules and seeds are "
    "judged per field",
    "account.adimages.create": "an uploaded image serves only in an ad",
    "account.insights.create": "an async report only reads",
    "campaign.insights.create": "an async report only reads",
    "adset.insights.create": "an async report only reads",
    "ad.insights.create": "an async report only reads",
    "adrule.preview.create": "it shows what a rule would act on and changes nothing",
}
# Operations reviewed and kept off ROUTINE, and why: every call of theirs is high risk.
NOT_ROUTINE: dict[str, str] = {
    "account.account_controls.create": "it changes the ad account's audience and placement "
    "controls for every campaign",
    "account.ad_place_page_sets.create": "it sets the places ads may target",
    "account.ad_place_page_sets_async.create": "it sets the places ads may target",
    "account.adcreatives.create": "a creative holds what an ad publishes and where it sends people",
    "account.adimages.delete": "deleting can't be undone",
    "account.adplayables.create": "it uploads playable content that ads publish",
    "account.adspixels.create": "it creates a tracking pixel",
    "account.advideos.create": "it uploads a video, which can be published",
    "account.advideos.delete": "deleting can't be undone",
    "account.asyncadcreatives.create": "it creates creatives in bulk",
    "account.asyncadrequestsets.create": "it creates ads in bulk",
    "account.block_list_drafts.create": "it changes where ads may run",
    "account.brand_safety_content_filter_levels.create": "it changes where ads may run",
    "account.campaigns.delete": "it deletes campaigns in bulk",
    "account.customconversions.create": "it changes what counts as a conversion, which bidding "
    "follows",
    "account.message_campaign.create": "it sends messages to people",
    "account.messages.create": "it sends messages to people",
    "account.product_audiences.create": "it builds audiences from a catalog's visitors",
    "account.publisher_block_lists.create": "it changes where ads may run",
    "account.reachfrequencypredictions.create": "a reservation commits the account to buy reach",
    "account.recommendations.create": "it applies Meta's recommendation to the ad account",
    "account.tracking.create": "it changes what every ad of the account tracks",
    "account.value_rule_set.create": "value rules raise bids for some people",
    "account.value_rule_set_translation.create": "value rules raise bids for some people",
    "account.video_ads.create": "it publishes a video",
    "ad.delete": "deleting can't be undone",
    "adcreative.delete": "deleting can't be undone",
    "adrule.delete": "deleting can't be undone",
    "adrule.execute.create": "it runs the rule now",
    "adset.adlabels.delete": "deleting can't be undone",
    "adset.delete": "deleting can't be undone",
    "campaign.delete": "deleting can't be undone",
    "customaudience.delete": "deleting can't be undone",
    "customconversion.delete": "deleting can't be undone",
}
# Keys (compared without case) a routine change may set, at any depth. Names, labels and the ids
# an update or a paused create needs (every id is still read and checked to be in the ad account);
# the status, budget, spend, bid and pacing keys, which the classifiers judge in full (a raise, a
# status that serves); a paused copy's options; an image upload; an async report's parameters.
# Anything else, such as targeting, promoted_object, tracking_specs, a creative's spec, schedules
# or value rules, makes the change high until someone reviews it here.
BENIGN: frozenset[str] = _words(
    # names, labels, references
    "id name description adlabels account_id campaign_id adset_id creative creative_id "
    # judged by the classifiers
    "status configured_status status_option daily_budget lifetime_budget spend_cap "
    "daily_spend_cap lifetime_spend_cap daily_min_spend_target lifetime_min_spend_target "
    "bid_amount bid_strategy pacing_type "
    # a campaign's kind, set when it is created; budget sharing off, on a create only (owner,
    # 2026-11-28: `_api._routine_reasons` makes it high when on or in an update)
    "objective special_ad_categories is_adset_budget_sharing_enabled "
    # a paused copy
    "deep_copy rename_options rename_strategy rename_prefix rename_suffix "
    # an image upload
    "bytes copy_from source_account_id hash "
    # an async report
    "level fields date_preset time_range since until time_increment breakdowns "
    "action_breakdowns action_attribution_windows action_report_time filtering field "
    "operator value"
)

# What every answer leaves out, by key, at any depth (searched without case): logins and secrets;
# signed or expiring links (previews, downloads, report and file links, Meta's image and video
# addresses); webhooks; people (e-mails, phone numbers, leads, contacts, users and logins, who
# made a change, a video's uploader, a study's viewers); billing, payment, tax, the business and
# who pays or benefits (payor, payer, beneficiary, every "dsa_" field).
HIDDEN = re.compile(
    r"token|secret|password|credential|appsecret|(^|_)salts?$|"
    r"preview|iframe|shareable|download|file_?url|report_url|embed_html|"
    r"^(source|source_url|source_zip|url|url_\d+\w*|picture|thumb|thumbnail_url|image_url|"
    r"icon_url|logo_url|photo_url|profile_picture_url)$|"
    r"webhook|callback|notification_ur[il]|"
    r"e_?mail|(^|_)phones?(_numbers?)?$|whatsapp_number|"
    r"(^|_)leads$|leadgen|field_data|contact|login|(^|_)actor|creator|created_by|updated_by|"
    r"^from$|owner|viewers|birthday|personal|^users?$|user_?name|(^|_)user_id|user_tasks|"
    r"user_roles?|user_access|update_user|accepting_user|^uid$|"
    r"billing|payment|funding|invoice|(^|_)tax|(^|_)balance|credit|payor|payer|beneficiary|dsa_|regional_regulation_identities|end_advertiser|"
    r"business|"
    r"address(?!_string)|io_number|prepay",
    re.IGNORECASE,
)
# Text that is a signed or expiring link wherever it is (Meta's CDN, a preview iframe, a signed
# query): left out of every answer.
SIGNED_TEXT = re.compile(
    r"fbcdn\.net|fbsbx\.com|preview_iframe|<iframe|facebook\.com/ads/api/preview|"
    r"[?&](oh|oe|_nc_sid|signature|sig|x-amz-signature)=",
    re.IGNORECASE,
)

# The activity log's event types that are answered: changes to campaigns, ad sets, ads, creatives,
# images and audiences, and delivery events. Every other row is dropped (who was given or lost
# access, billing charges and refunds, funding sources, spend limits, business details, agency
# fees, audiences shared with other accounts, and any type Meta adds later).
ACTIVITY_SHOWN: frozenset[str] = _words(
    "ad_review_approved ad_review_declined add_images campaign_ended "
    "campaign_spending_limit_reached conversion_event_updated create_ad create_ad_set "
    "create_audience create_campaign_group create_campaign_legacy delete_audience "
    "delete_images di_ad_set_learning_stage_exit edit_and_update_ad_creative edit_images "
    "first_delivery_event lifetime_budget_spent merge_campaigns update_ad_audience_persona "
    "update_ad_bid_info update_ad_bid_type update_ad_creative update_ad_friendly_name "
    "update_ad_labels update_ad_run_status update_ad_run_status_to_be_set_after_review "
    "update_ad_set_ad_keywords update_ad_set_bid_adjustments update_ad_set_bid_strategy "
    "update_ad_set_bidding update_ad_set_budget update_ad_set_budget_scaling_cost_target "
    "update_ad_set_budget_scaling_extra_budget update_ad_set_budget_scaling_status "
    "update_ad_set_cost_bidding_mode update_ad_set_duration "
    "update_ad_set_learning_stage_status update_ad_set_min_spend_target update_ad_set_name "
    "update_ad_set_optimization_goal update_ad_set_run_status update_ad_set_spend_cap "
    "update_ad_set_target_spec update_ad_set_value_rules update_ad_targets_spec "
    "update_adgroup_stop_delivery update_audience update_budget_flex_toggle_status "
    "update_campaign_ad_scheduling update_campaign_budget "
    "update_campaign_budget_optimization_toggling_status "
    "update_campaign_budget_scheduling_state update_campaign_budget_split "
    "update_campaign_conversion_goal update_campaign_delivery_destination "
    "update_campaign_delivery_type update_campaign_group_ad_scheduling "
    "update_campaign_group_budget_scaling_cost_target "
    "update_campaign_group_budget_scaling_extra_budget "
    "update_campaign_group_budget_scaling_status "
    "update_campaign_group_budget_scheduling_state update_campaign_group_delivery_type "
    "update_campaign_group_high_demand_periods update_campaign_group_spend_cap "
    "update_campaign_high_demand_periods update_campaign_name update_campaign_run_status "
    "update_campaign_schedule update_campaign_value_adjustment_rule "
    "update_delivery_type_cross_level_shift"
)
# Reviewed and dropped (the test checks the SDK's every event type is on one of the two lists).
ACTIVITY_DROPPED: frozenset[str] = _words(
    "accept_custom_audience_appeal account_spending_limit_reached "
    "ad_account_add_user_to_role ad_account_billing_charge ad_account_billing_charge_failed "
    "ad_account_billing_chargeback ad_account_billing_chargeback_reversal "
    "ad_account_billing_decline ad_account_billing_refund ad_account_remove_spend_limit "
    "ad_account_remove_user_from_role ad_account_reset_spend_limit "
    "ad_account_set_business_information ad_account_update_audience_type_url_parameter "
    "ad_account_update_spend_limit ad_account_update_status "
    "adaccount_update_audience_segment add_funding_source "
    "apply_restrictions_custom_audience billing_event create_adaccount_agency_fee "
    "create_campaign_group_agency_fee create_custom_audience_appeal funding_event_initiated "
    "funding_event_successful receive_audience reject_custom_audience_appeal "
    "remove_funding_source remove_shared_audience share_audience unknown unshare_audience "
    "update_adaccount_agency_fee update_adaccount_agency_fee_status "
    "update_campaign_group_agency_fee"
)

# The SDK classes the registry describes, as its type names.
DESCRIBED: dict[str, str] = {
    "AdAccount": "account",
    "Campaign": "campaign",
    "AdSet": "adset",
    "Ad": "ad",
    "AdCreative": "adcreative",
    "CustomAudience": "customaudience",
    "CustomConversion": "customconversion",
    "AdRule": "adrule",
    "AdReportRun": "adreportrun",
}
# What every read answers: its items' SDK class (the SDK request's `target_class`; a test checks
# it against the installed SDK).
ITEM_CLASS: dict[str, str] = {
    "account.account_controls.list": "AdAccountBusinessConstraints",
    "account.activities.list": "AdActivity",
    "account.ad_place_page_sets.list": "AdPlacePageSet",
    "account.ad_saved_keywords.list": "AdSavedKeywords",
    "account.ad_studies.list": "AdStudy",
    "account.adcloudplayables.list": "CloudGame",
    "account.adcreatives.list": "AdCreative",
    "account.adcreativesbylabels.list": "AdCreative",
    "account.adimages.list": "AdImage",
    "account.adlabels.list": "AdLabel",
    "account.adplayables.list": "PlayableContent",
    "account.adrules_history.list": "AdAccountAdRulesHistory",
    "account.adrules_library.list": "AdRule",
    "account.ads.list": "Ad",
    "account.ads_reporting_mmm_reports.list": "AdsReportBuilderMMMReport",
    "account.ads_reporting_mmm_schedulers.list": "AdsReportBuilderMMMReportScheduler",
    "account.ads_volume.list": "AdAccountAdVolume",
    "account.adsbylabels.list": "Ad",
    "account.adsets.list": "AdSet",
    "account.adsetsbylabels.list": "AdSet",
    "account.adspixels.list": "AdsPixel",
    "account.advertisable_applications.list": "Application",
    "account.advideos.list": "AdVideo",
    "account.affectedadsets.list": "AdSet",
    "account.applications.list": "Application",
    "account.async_requests.list": "AsyncRequest",
    "account.asyncadcreatives.list": "AdAsyncRequestSet",
    "account.asyncadrequestsets.list": "AdAsyncRequestSet",
    "account.audience_funnel.list": "AudienceFunnel",
    "account.broadtargetingcategories.list": "BroadTargetingCategories",
    "account.campaigns.list": "Campaign",
    "account.campaignsbylabels.list": "Campaign",
    "account.connected_instagram_accounts.list": "IGUser",
    "account.connected_instagram_accounts_with_iabp.list": "IGUser",
    "account.conversion_goals.list": "AdsConversionGoal",
    "account.customaudiences.list": "CustomAudience",
    "account.customconversions.list": "CustomConversion",
    "account.delivery_estimate.list": "AdAccountDeliveryEstimate",
    "account.deprecatedtargetingadsets.list": "AdSet",
    "account.dsa_recommendations.list": "AdAccountDsaRecommendations",
    "account.generatepreviews.list": "AdPreview",
    "account.get": "AdAccount",
    "account.impacting_ad_studies.list": "AdStudy",
    "account.insights.list": "AdsInsights",
    "account.instagram_accounts.list": "IGUser",
    "account.ios_fourteen_campaign_limits.list": "AdAccountIosFourteenCampaignLimits",
    "account.matched_search_applications.list": "AdAccountMatchedSearchApplicationsEdgeData",
    "account.max_bid.list": "AdAccountMaxBid",
    "account.mcmeconversions.list": "AdsMcmeConversion",
    "account.message_delivery_estimate.list": "MessageDeliveryEstimate",
    "account.minimum_budgets.list": "MinimumBudget",
    "account.promote_pages.list": "Page",
    "account.publisher_block_lists.list": "PublisherBlockList",
    "account.reachestimate.list": "AdAccountReachEstimate",
    "account.reachfrequencypredictions.list": "ReachFrequencyPrediction",
    "account.recommendations.list": "AdAccountRecommendations",
    "account.saved_audiences.list": "SavedAudience",
    "account.targetingbrowse.list": "AdAccountTargetingUnified",
    "account.targetingsearch.list": "AdAccountTargetingUnified",
    "account.targetingsentencelines.list": "TargetingSentenceLine",
    "account.targetingsuggestions.list": "AdAccountTargetingUnified",
    "account.targetingvalidation.list": "AdAccountTargetingUnified",
    "account.tracking.list": "AdAccountTrackingData",
    "account.users.list": "AdAccountUser",
    "account.value_rule_set.list": "AdsValueAdjustmentRuleCollection",
    "account.video_ads.list": "AdVideo",
    "ad.adcreatives.list": "AdCreative",
    "ad.adrules_governed.list": "AdRule",
    "ad.copies.list": "Ad",
    "ad.get": "Ad",
    "ad.insights.list": "AdsInsights",
    "ad.previews.list": "AdPreview",
    "ad.targetingsentencelines.list": "TargetingSentenceLine",
    "adcreative.creative_insights.list": "AdCreativeInsights",
    "adcreative.get": "AdCreative",
    "adcreative.previews.list": "AdPreview",
    "adreportrun.get": "AdReportRun",
    "adreportrun.insights.list": "AdsInsights",
    "adrule.get": "AdRule",
    "adrule.history.list": "AdRuleHistory",
    "adset.activities.list": "AdActivity",
    "adset.ad_studies.list": "AdStudy",
    "adset.adcreatives.list": "AdCreative",
    "adset.adrules_governed.list": "AdRule",
    "adset.ads.list": "Ad",
    "adset.asyncadrequests.list": "AdAsyncRequest",
    "adset.budget_schedules.list": "HighDemandPeriod",
    "adset.copies.list": "AdSet",
    "adset.delivery_estimate.list": "AdCampaignDeliveryEstimate",
    "adset.get": "AdSet",
    "adset.insights.list": "AdsInsights",
    "adset.message_delivery_estimate.list": "MessageDeliveryEstimate",
    "adset.targetingsentencelines.list": "TargetingSentenceLine",
    "campaign.ad_studies.list": "AdStudy",
    "campaign.adrules_governed.list": "AdRule",
    "campaign.ads.list": "Ad",
    "campaign.adsets.list": "AdSet",
    "campaign.budget_schedules.list": "HighDemandPeriod",
    "campaign.copies.list": "Campaign",
    "campaign.get": "Campaign",
    "campaign.insights.list": "AdsInsights",
    "customaudience.ads.list": "Ad",
    "customaudience.get": "CustomAudience",
    "customaudience.health.list": "CustomAudienceHealth",
    "customconversion.get": "CustomConversion",
    "customconversion.stats.list": "CustomConversionStatsResult",
}
# Reads whose answers are filtered row by row (the activity log by event type, previews whose
# `body` alone may keep its link, an audience's ads by account): read with the operation itself,
# never as an expansion inside another read (the people with access can't be: FIELD_NEVER).
OPERATION_ONLY: frozenset[str] = frozenset(
    {
        *(name for name, klass in ITEM_CLASS.items() if klass in ("AdActivity", "AdPreview")),
        "customaudience.ads.list",
    }
)


_fields = _words


# The fields read of each class the registry doesn't describe: the SDK's fields without those
# about access, the business, billing, people, logins and signed files (a video's uploader and
# file, a Page's contacts and roles, a study's contacts and viewers, a request set's webhook).
# A class not listed answers id only.
ITEM_FIELDS: dict[str, frozenset[str]] = {
    "AdAccountAdRulesHistory": _fields(
        "evaluation_spec exception_code exception_message execution_spec is_manual results "
        "rule_id schedule_spec timestamp "
    ),
    "AdAccountAdVolume": _fields(
        "ad_limit_set_by_page_admin ads_running_or_in_review_count "
        "ads_running_or_in_review_count_subject_to_limit_set_by_page "
        "current_account_ads_running_or_in_review_count future_limit_activation_date "
        "future_limit_on_ads_running_or_in_review limit_on_ads_running_or_in_review "
        "recommendations "
    ),
    "AdAccountBusinessConstraints": _fields(
        "audience_controls campaigns_with_error is_age_restriction_enabled "
        "is_gender_exclusion_enabled placement_controls placement_controls_per_objective "
        "status "
    ),
    "AdAccountDeliveryEstimate": _fields(
        "estimate_mau_lower_bound estimate_mau_upper_bound estimate_ready "
        "targeting_optimization_types "
    ),
    # its only field, `recommendations`, lists suggested payer and beneficiary names: id only
    "AdAccountDsaRecommendations": _fields("id "),
    "AdAccountIosFourteenCampaignLimits": _fields(
        "campaign_group_limit campaign_group_limits_details campaign_limit "
    ),
    "AdAccountMatchedSearchApplicationsEdgeData": _fields(
        "app_id are_app_events_unavailable name search_source_store store unique_id "
    ),
    "AdAccountMaxBid": _fields("max_bid "),
    "AdAccountReachEstimate": _fields("estimate_ready "),
    "AdAccountRecommendations": _fields(
        "asc_fragmentation_parameters autoflow_parameters extra_data fragmentation_parameters "
        "music_parameters recommendation_signature recommendations "
        "scale_good_campaign_parameters "
    ),
    "AdAccountTargetingUnified": _fields(
        "audience_size_lower_bound audience_size_upper_bound conversion_lift description id "
        "info info_title is_recommendation is_youth_ads_age_gated key link name parent path "
        "performance_rating raw_name recommendation_model search_interest_id source spend "
        "type valid "
    ),
    "AdAccountTrackingData": _fields("tracking_specs "),
    "AdActivity": _fields(
        "application_id application_name date_time_in_timezone event_time event_type "
        "extra_data object_id object_name object_type tool translated_event_type "
    ),
    "AdAsyncRequest": _fields(
        "async_request_set created_time id input result scope_object_id status type updated_time "
    ),
    "AdAsyncRequestSet": _fields(
        "ad_specs canceled_count created_time creative_spec error_count id in_progress_count "
        "initial_count is_completed name notification_mode notification_result "
        "notification_status success_count total_count updated_time "
    ),
    "AdCampaignDeliveryEstimate": _fields(
        "estimate_mau_lower_bound estimate_mau_upper_bound estimate_ready "
        "targeting_optimization_types "
    ),
    "AdCreativeInsights": _fields("aesthetics "),
    "AdImage": _fields(
        "account_id created_time creatives filename hash height id "
        "is_associated_creatives_in_adgroups name original_height original_width "
        "permalink_url status updated_time width "
    ),
    "AdLabel": _fields("created_time id name updated_time "),
    "AdPlacePageSet": _fields(
        "account_id id location_types name pages_count parent_page targeted_area_type "
    ),
    "AdPreview": _fields("body transformation_spec "),
    # the people with access to the granted ad account (owner, 2026-11-27): Graph's AdAccountUser
    # has these three fields only, no e-mail
    "AdAccountUser": _fields("id name tasks "),
    "AdRuleHistory": _fields(
        "evaluation_spec exception_code exception_message execution_spec is_manual results "
        "schedule_spec timestamp "
    ),
    "AdSavedKeywords": _fields("id keywords name run_status time_created time_updated "),
    "AdStudy": _fields(
        "canceled_time cells confidence_level cooldown_start_time created_time "
        "creative_test_config description end_time id name objectives observation_end_time "
        "results_first_available_date start_time type updated_time "
    ),
    "AdVideo": _fields(
        "content_category created_time custom_labels description id is_instagram_eligible "
        "length permalink_url post_views published status title universal_video_id "
        "updated_time views "
    ),
    "AdsConversionGoal": _fields(
        "conversion_event_value_source description goal_creation_method id name "
        "performance_goal update_status "
    ),
    "AdsInsights": _fields(
        "account_currency account_id account_name action_values actions ad_click_actions "
        "ad_id ad_impression_actions ad_name adset_end adset_id adset_name adset_start "
        "advanced_actions_28d_view advanced_reach_1d_lookback advanced_reach_28d_lookback "
        "advanced_reach_7d_lookback age_targeting aggregated_play_time_per_reach "
        "anchor_event_attribution_setting anchor_events_performance_indicator "
        "attribution_setting auction_bid auction_competitiveness auction_max_competitor_bid "
        "average_purchases_conversion_value buying_type campaign_id campaign_name "
        "canvas_avg_view_percent canvas_avg_view_time catalog_segment_actions "
        "catalog_segment_value catalog_segment_value_mobile_purchase_roas "
        "catalog_segment_value_omni_purchase_roas catalog_segment_value_website_purchase_roas "
        "clicks configurable_attribution_action configurable_attribution_actionvalue "
        "configurable_audience_overlap_reach configurable_audience_overlap_with_conv_action "
        "configurable_audience_overlap_with_conv_converters "
        "configurable_audience_overlap_with_conv_exposure_cost "
        "configurable_audience_overlap_with_conv_exposure_impressions "
        "configurable_audience_overlap_with_conv_exposure_reach "
        "configurable_creative_format_performance_adset_count "
        "configurable_creative_format_performance_clicks "
        "configurable_creative_format_performance_conversions "
        "configurable_creative_format_performance_converters "
        "configurable_creative_format_performance_impressions "
        "configurable_creative_format_performance_spend "
        "configurable_placement_ptc_conversions configurable_placement_ptc_converters "
        "configurable_placement_ptc_reach configurable_reachbyfrequency_action "
        "configurable_reachbyfrequency_converters_count "
        "configurable_reachbyfrequency_impressions_cost "
        "configurable_reachbyfrequency_impressions_count configurable_reachbyfrequency_reach "
        "conversion_lead_rate conversion_rate_ranking conversion_values conversions "
        "converted_product_app_custom_event_fb_mobile_purchase "
        "converted_product_app_custom_event_fb_mobile_purchase_value "
        "converted_product_offline_purchase converted_product_offline_purchase_value "
        "converted_product_omni_purchase converted_product_omni_purchase_values "
        "converted_product_quantity converted_product_value "
        "converted_product_website_pixel_purchase "
        "converted_product_website_pixel_purchase_value "
        "converted_promoted_product_app_custom_event_fb_mobile_purchase "
        "converted_promoted_product_app_custom_event_fb_mobile_purchase_value "
        "converted_promoted_product_offline_purchase "
        "converted_promoted_product_offline_purchase_value "
        "converted_promoted_product_omni_purchase "
        "converted_promoted_product_omni_purchase_values converted_promoted_product_quantity "
        "converted_promoted_product_value converted_promoted_product_website_pixel_purchase "
        "converted_promoted_product_website_pixel_purchase_value cost_per_15_sec_video_view "
        "cost_per_2_sec_continuous_video_view cost_per_6_sec_video_view cost_per_action_type "
        "cost_per_ad_click cost_per_conversion cost_per_conversion_lead "
        "cost_per_dda_countby_convs cost_per_estimated_ad_recallers "
        "cost_per_inline_link_click cost_per_inline_post_engagement "
        "cost_per_message_delivered cost_per_objective_result "
        "cost_per_one_thousand_ad_impression cost_per_outbound_click cost_per_result "
        "cost_per_thruplay cost_per_unique_action_type cost_per_unique_click "
        "cost_per_unique_conversion cost_per_unique_inline_link_click "
        "cost_per_unique_outbound_click cpc cpm cpp created_time creative_diversity_data "
        "creative_diversity_label creative_diversity_score creative_fatigue_summary "
        "creative_fatigued_ads creative_media_type ctr date_start date_stop dda_countby_convs "
        "dda_results engagement_rate_ranking estimated_ad_recall_rate "
        "estimated_ad_recall_rate_lower_bound estimated_ad_recall_rate_upper_bound "
        "estimated_ad_recallers estimated_ad_recallers_lower_bound "
        "estimated_ad_recallers_upper_bound frequency full_view_impressions full_view_reach "
        "gender_targeting impressions inline_link_click_ctr inline_link_clicks "
        "inline_post_engagement instagram_profile_follow instagram_profile_visits "
        "instagram_upcoming_event_reminders_set instant_experience_clicks_to_open "
        "instant_experience_clicks_to_start instant_experience_outbound_clicks "
        "interactive_component_tap labels landing_page_view_actions_per_link_click "
        "landing_page_view_per_link_click landing_page_view_per_purchase_rate "
        "link_clicks_per_results location marketing_messages_click_rate_benchmark "
        "marketing_messages_cost_per_delivered marketing_messages_cost_per_link_btn_click "
        "marketing_messages_delivered marketing_messages_delivery_rate "
        "marketing_messages_link_btn_click marketing_messages_link_btn_click_rate "
        "marketing_messages_media_view_rate marketing_messages_phone_call_btn_click_rate "
        "marketing_messages_quick_reply_btn_click "
        "marketing_messages_quick_reply_btn_click_rate marketing_messages_read "
        "marketing_messages_read_rate marketing_messages_read_rate_benchmark "
        "marketing_messages_sent marketing_messages_spend marketing_messages_spend_currency "
        "messages_delivered messages_delivered_ctr mobile_app_purchase_roas msa_seller_budget "
        "multi_event_conversion_attribution_setting objective objective_result_rate "
        "objective_results onsite_conversion_messaging_detected_purchase_deduped "
        "opportunity_score_l4 optimization_goal outbound_clicks outbound_clicks_ctr "
        "place_page_name playable_average_game_length playable_game_start_rate "
        "product_group_retailer_id product_retailer_id product_views "
        "purchase_per_landing_page_view purchase_roas purchases_per_link_click "
        "qualifying_question_qualify_answer_rate quality_ranking reach read_rate result_rate "
        "result_values_performance_indicator results shop_clicks shops_assisted_purchases "
        "social_spend spend total_card_view total_postbacks total_postbacks_detailed "
        "total_postbacks_detailed_v4 unique_actions unique_clicks unique_conversions "
        "unique_ctr unique_inline_link_click_ctr unique_inline_link_clicks "
        "unique_link_clicks_ctr unique_outbound_clicks unique_outbound_clicks_ctr "
        "unique_video_continuous_2_sec_watched_actions unique_video_view_15_sec updated_time "
        "video_15_sec_watched_actions video_30_sec_watched_actions "
        "video_6_sec_watched_actions video_avg_time_watched_actions "
        "video_continuous_2_sec_watched_actions video_p100_watched_actions "
        "video_p25_watched_actions video_p50_watched_actions video_p75_watched_actions "
        "video_p95_watched_actions video_play_actions video_play_curve_actions "
        "video_play_retention_0_to_15s_actions video_play_retention_20_to_60s_actions "
        "video_play_retention_graph_actions video_thruplay_watched_actions "
        "video_time_watched_actions video_view_per_impression website_ctr "
        "website_purchase_roas wish_bid "
    ),
    "AdsMcmeConversion": _fields(
        "creation_time description id is_archived mcme_conversion_type name omnichannel_object_id "
    ),
    "AdsPixel": _fields(
        "automatic_matching_fields code creation_time data_use_setting description "
        "duplicate_entries enable_automatic_matching event_stats event_time_max "
        "event_time_min first_party_cookie_status id is_crm is_restricted_use is_unavailable "
        "last_fired_time match_rate_approx matched_entries name usage valid_entries "
    ),
    "AdsReportBuilderMMMReport": _fields(
        "async_status export_format export_name export_type has_seen id mmm_status time_start "
    ),
    "AdsReportBuilderMMMReportScheduler": _fields("filtering id report_name schedule_frequency "),
    "AdsValueAdjustmentRuleCollection": _fields(
        "entry_point id is_default_setting last_attach_time name origin product_type rules status "
    ),
    "Application": _fields(
        "category id link name object_store_urls subcategory supported_platforms "
    ),
    "AsyncRequest": _fields("id result status type "),
    "AudienceFunnel": _fields(
        "audience_type_param_name audience_type_param_tags custom_audience_groups_info "
    ),
    "BroadTargetingCategories": _fields(
        "category_description id name parent_category path size_lower_bound size_upper_bound "
        "source type type_name untranslated_name untranslated_parent_name "
    ),
    "CloudGame": _fields(
        "id name playable_ad_file_size playable_ad_orientation playable_ad_package_name "
        "playable_ad_reject_reason playable_ad_status playable_ad_upload_time "
    ),
    "CustomAudienceHealth": _fields("health "),
    "CustomConversionStatsResult": _fields("aggregation data timestamp "),
    "HighDemandPeriod": _fields(
        "ad_object_id budget_value budget_value_type id recurrence_type time_end time_start "
        "weekly_schedule "
    ),
    "IGUser": _fields(
        "followers_count follows_count id ig_id is_published media_count name website "
    ),
    "MessageDeliveryEstimate": _fields(
        "estimate_cost estimate_cost_lower_bound estimate_cost_upper_bound "
        "estimate_coverage_lower_bound estimate_coverage_upper_bound estimate_delivery "
        "estimate_delivery_lower_bound estimate_delivery_upper_bound estimate_status "
    ),
    "MinimumBudget": _fields(
        "currency min_daily_budget_high_freq min_daily_budget_imp min_daily_budget_low_freq "
        "min_daily_budget_video_views "
    ),
    "Page": _fields(
        "category fan_count followers_count id is_published link name verification_status website "
    ),
    "PlayableContent": _fields("app_id id name "),
    "PublisherBlockList": _fields(
        "app_publishers id is_auto_blocking_on is_eligible_at_campaign_level last_update_time "
        "name web_publishers "
    ),
    "ReachFrequencyPrediction": _fields(
        "account_id action activity_status ad_formats auction_entry_option_index "
        "audience_size_lower_bound audience_size_upper_bound budget buying_type "
        "campaign_group_id campaign_id campaign_time_start campaign_time_stop cpm currency "
        "curve_budget_reach curve_reach daily_grp_curve daily_impression_curve "
        "daily_impression_curve_map day_parting_schedule deal_id destination_id "
        "destination_ids end_time exceptions existing_campaign_id expiration_time "
        "external_budget external_impression external_maximum_budget "
        "external_maximum_impression external_maximum_reach external_minimum_budget "
        "external_minimum_impression external_minimum_reach external_reach feed_ratio_0000 "
        "frequency_cap frequency_distribution_map frequency_distribution_map_agg "
        "grp_audience_size grp_avg_probability_map grp_buying grp_country_audience_size "
        "grp_curve grp_dmas_audience_size grp_filtering_threshold_00 grp_points grp_ratio "
        "grp_reach_ratio grp_status holdout_percentage id impression impression_curve "
        "instagram_destination_id instream_packages interval_frequency_cap "
        "interval_frequency_cap_reset_period is_bonus_media is_conversion_goal is_full_view "
        "is_higher_average_frequency is_io is_reach_and_frequency_io_buying "
        "is_reserved_buying is_trp meta_moment_maker_spec name num_curve_points objective "
        "objective_name odax_objective odax_objective_name optimization_goal "
        "optimization_goal_name pause_periods percent_reach_at_target_frequency "
        "placement_breakdown placement_breakdown_map plan_name plan_type prediction_mode "
        "prediction_progress product_type reach reference_id reservation_status "
        "rf_prediction_id rf_prediction_id_to_release rf_prediction_id_to_share start_time "
        "status status_message stop_time story_event_type target_cpm target_frequency "
        "target_frequency_reset_period target_spec time_created time_updated timezone_id "
        "timezone_name topline_id trending_topics_spec video_view_length_constraint viewtag "
    ),
    "SavedAudience": _fields(
        "approximate_count_lower_bound approximate_count_upper_bound delete_time description "
        "id name operation_status page_deletion_marked_delete_time run_status sentence_lines "
        "targeting time_created time_updated "
    ),
    "TargetingSentenceLine": _fields("id params targetingsentencelines "),
}
# The fields a read sends when the client names none, where id, name and status don't fit.
DEFAULT_FIELDS: dict[str, tuple[str, ...]] = {
    "AdsInsights": ("date_start", "date_stop", "impressions", "clicks", "spend"),
    "AdAccountUser": ("id", "name", "tasks"),
    "AdActivity": (
        "event_time",
        "event_type",
        "translated_event_type",
        "object_id",
        "object_name",
        "object_type",
    ),
}
# Classes whose answer rows keep only these keys, whatever else Graph sends: the people with
# access answer their id, name and tasks (roles), never another people field.
ANSWER_ONLY: dict[str, frozenset[str]] = {"AdAccountUser": ITEM_FIELDS["AdAccountUser"]}
