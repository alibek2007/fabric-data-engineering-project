/* =====================================================================================
   Row-Level Security (Phase 5, optional) — borough-scoped access in the Warehouse
   -------------------------------------------------------------------------------------
   Borough analysts see only their borough's air-quality facts and zones; members of the
   mapping table with Borough = '*' (city-wide planners) see everything.
   The same rule is mirrored in the Power BI semantic model (docs/governance.md) for
   Direct Lake reports, because RLS defined here applies to SQL/DirectQuery access.
   ===================================================================================== */
CREATE SCHEMA rls;
GO

CREATE TABLE rls.UserBoroughAccess (
    UserPrincipalName varchar(256) NOT NULL,
    Borough           varchar(32)  NOT NULL      -- '*' = all boroughs
);
GO

-- Example assignments (replace with real Entra ID UPNs)
INSERT INTO rls.UserBoroughAccess VALUES
    ('planner@contoso.onmicrosoft.com',  '*'),
    ('manhattan.analyst@contoso.onmicrosoft.com', 'Manhattan'),
    ('queens.analyst@contoso.onmicrosoft.com',    'Queens');
GO

CREATE FUNCTION rls.fn_borough_predicate (@BoroughKey int)
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN
    SELECT 1 AS allowed
    FROM rls.UserBoroughAccess AS u
    JOIN dbo.DimBorough AS b ON (u.Borough = b.Borough OR u.Borough = '*')
    WHERE b.BoroughKey = @BoroughKey
      AND u.UserPrincipalName = USER_NAME();
GO

CREATE SECURITY POLICY rls.BoroughFilter
    ADD FILTER PREDICATE rls.fn_borough_predicate(BoroughKey) ON dbo.FactAirQualityDaily,
    ADD FILTER PREDICATE rls.fn_borough_predicate(BoroughKey) ON dbo.DimZone
WITH (STATE = ON);
GO

-- Workspace Admins/Members bypass nothing: test as a Viewer with
--   EXECUTE AS USER = 'queens.analyst@contoso.onmicrosoft.com'; SELECT DISTINCT Borough FROM dbo.DimZone; REVERT;
