package inventory

import (
	"errors"
	"strings"
)

var (
	ErrInvalidProductID = errors.New("invalid product id")
	ErrInvalidName      = errors.New("invalid product name")
	ErrInvalidStock     = errors.New("invalid stock")
	ErrProductNotFound  = errors.New("product not found")
)

func ValidateProduct(productID, name string, stock int) error {
	if strings.TrimSpace(productID) == "" {
		return ErrInvalidProductID
	}
	if strings.TrimSpace(name) == "" {
		return ErrInvalidName
	}
	if stock < 0 {
		return ErrInvalidStock
	}
	return nil
}

func ValidateStockSet(productID string, quantity int) error {
	if strings.TrimSpace(productID) == "" {
		return ErrInvalidProductID
	}
	if quantity < 0 {
		return ErrInvalidStock
	}
	return nil
}

func ValidateStockAdd(productID string, quantity int) error {
	if strings.TrimSpace(productID) == "" {
		return ErrInvalidProductID
	}
	if quantity <= 0 {
		return ErrInvalidStock
	}
	return nil
}
