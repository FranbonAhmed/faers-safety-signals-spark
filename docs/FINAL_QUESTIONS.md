# Final project questions

These questions match fields available in openFDA FAERS and the corrected analytical tables. NLP is not a required section here because the selected openFDA drug-event records primarily contain structured drug and MedDRA reaction terms rather than free-text clinical narratives.

## EDA

1. Which standardized primary and secondary suspect drugs and reported indications appear most frequently in latest-version FAERS reports, and how sensitive are rankings to using primary suspects only?
2. How do reported reaction profiles vary across age group and reported sex when missing demographic values remain in an explicit Unknown category?
3. How do quarterly report volumes change across the verified study period, and which changes remain after separating initial records from later report versions?
4. For the most frequently reported suspect drugs, which reaction terms occur most often, both as counts and as a share of that drug's reports?
5. How do the proportions of reports recording hospitalization or death vary by age group, reported sex, and commonly reported suspect drug?

## Statistical analysis and machine learning

6. Which drug–reaction pairs show disproportionate reporting according to ROR and PRR after applying minimum report counts and 95% confidence intervals?
7. Can demographics, reporter characteristics, calendar information, and report-level drug/reaction counts classify recorded report seriousness on a later-year holdout better than a majority baseline, without using outcome flags or reaction names as target leakage?
8. Can K-means clustering group sufficiently reported drugs by normalized reaction profiles, and are the clusters stable and clinically interpretable under alternate values of K?
9. With at least 20 verified quarters, can historical drug-specific reporting volume predict the next quarter better than a lag-one baseline on the final four quarters?
10. After accounting for each drug's recent reporting history, which drug-quarter combinations show unusually large increases, and do source completeness or reporting artifacts explain the strongest anomalies?

Question 9 is conditional. If fewer than 20 quarters are available, replace it with this answerable EDA/statistics question:

> How stable are the top drug and reaction rankings across the available quarters, as measured by rank correlation and overlap among the top 20 terms?

