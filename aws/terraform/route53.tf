# ============================================================
#  Route 53 — NOT USED
#
#  DNS for shanmu.me is managed at Namecheap (registrar DNS).
#  Migrating to Route 53 was skipped to preserve existing records:
#    - project.shanmu.me  → EC2 instance (separate app)
#    - stepsquad.shanmu.me → EC2 instance
#    - www.shanmu.me      → Netlify
#
#  Domain record for urbanmove.shanmu.me is a manual CNAME added
#  directly at Namecheap. ACM cert is validated via a manual CNAME
#  also added at Namecheap.
#
#  See: terraform output acm_validation_instructions
# ============================================================
