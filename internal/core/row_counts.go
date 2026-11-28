package core

type ECommerceRowCounts struct {
	Customers         int
	CustomerAddresses int
	Suppliers         int
	Products          int
	OrderHeaders      int
	OrderItems        int
	ProductCategories int
}

type ECommerceDSRowCounts struct {
	Customers             int
	CustomerAddresses     int
	CustomerDemographics  int
	HouseholdDemographics int
	Items                 int
	Promotions            int
	Stores                int
	CallCenters           int
	CatalogPages          int
	WebSites              int
	WebPages              int
	Warehouses            int
	Reasons               int
	ShipModes             int
	IncomeBands           int
	StoreSales            int
	StoreReturns          int
	CatalogSales          int
	CatalogReturns        int
	WebSales              int
	WebReturns            int
	Inventory             int
}

type FinancialRowCounts struct{ Companies, Exchanges, DailyStockPrices int }

type MedicalRowCounts struct{ Patients, Doctors, Clinics, Appointments int }
