# Priority score sensitivity

Re-scored 1000 synthetic Phase 2 requests. Baseline: weights {'severity': 0.35, 'domain_stress': 0.25, 'facility_impact': 0.2, 'complaint_density': 0.2}, High > 65, Medium > 45.
The weights are heuristic, not a validated municipal policy; this shows how much conclusions depend on them.

```
                                     scenario  high_count  high_overlap_%  category_changed_%  rank_corr
                                     baseline         198           100.0                 0.0     1.0000
         severity weight -0.10 (renormalised)         144            69.3                12.0     0.9877
         severity weight +0.10 (renormalised)         245            79.4                10.8     0.9950
    domain_stress weight -0.10 (renormalised)         224            82.7                 8.7     0.9939
    domain_stress weight +0.10 (renormalised)         174            82.4                 7.3     0.9946
  facility_impact weight -0.10 (renormalised)         177            82.0                11.9     0.9931
  facility_impact weight +0.10 (renormalised)         217            83.6                 9.9     0.9935
complaint_density weight -0.10 (renormalised)         281            68.1                14.3     0.9847
complaint_density weight +0.10 (renormalised)         143            69.7                11.6     0.9872
                    equal weights (0.25 each)         131            61.3                15.9     0.9679
                            High threshold 60         345            57.4                14.7     1.0000
                          Medium threshold 40         198           100.0                12.0     1.0000
                            High threshold 70          76            38.4                12.2     1.0000
                          Medium threshold 50         198           100.0                15.1     1.0000
```
