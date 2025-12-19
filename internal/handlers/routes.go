package handlers

import (
	"github.com/gofiber/fiber/v2"
)

type Routes struct {
}

func NewRoutes() *Routes {
	return &Routes{}
}

func (r *Routes) RegisterRoutes(api fiber.Router) {

}
