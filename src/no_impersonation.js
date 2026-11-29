export const noImpersonation = (req, res, next) => {
  if (req.currentUser?.isImpersonation) {
    return res.status(403).send("Action not allowed during impersonation");
  }
  next();
};
